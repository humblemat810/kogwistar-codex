mod common;

use std::collections::BTreeMap;

use codex_state::{ProjectRoot, ProjectSortKey, SortDirection};
use codex_thread_store::{
    ArchiveThreadParams, ThreadMetadataPatch, ThreadStore, UpdateThreadMetadataParams,
};
use kogwistar_codex::{KogwistarProjectStore, KogwistarThreadStore};
use kogwistar_store::{NamedProjectionWrite, ProjectionReadStore, ProjectionWriteStore};

use common::{backend, create_thread_params, thread_id};

fn roots() -> Vec<ProjectRoot> {
    vec![
        ProjectRoot {
            path: "/tmp/one".to_owned(),
        },
        ProjectRoot {
            path: "/tmp/two".to_owned(),
        },
    ]
}

#[tokio::test]
async fn project_lifecycle_idempotency_move_and_delete_assignments() {
    let backend = backend();
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let store = KogwistarProjectStore::new(backend, "workspace-a");
    let active = thread_id(720);
    let archived = thread_id(721);
    for thread in [active, archived] {
        threads
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
    }
    let created = store
        .create_project(
            "Work".to_owned(),
            roots(),
            BTreeMap::from([("color".to_owned(), "blue".to_owned())]),
            &[active.to_string(), archived.to_string()],
            "state:project-lifecycle",
        )
        .await
        .unwrap();
    assert!(created.created);
    let project = created.project;
    assert_eq!(project.position, 0);
    assert_eq!(project.roots, roots());
    assert!(store.thread_has_project(active, None).await.unwrap());
    assert!(store.thread_has_project(archived, None).await.unwrap());
    let replayed = store
        .create_project(
            "Ignored".to_owned(),
            Vec::new(),
            BTreeMap::new(),
            &[],
            "state:project-lifecycle",
        )
        .await
        .unwrap();
    assert!(!replayed.created);
    assert_eq!(replayed.project.id, project.id);
    assert_eq!(
        store
            .get_project_by_idempotency_key("state:project-lifecycle")
            .await
            .unwrap()
            .unwrap()
            .id,
        project.id
    );

    let unchanged = store
        .update_project(&project.id, None, None, None)
        .await
        .unwrap()
        .unwrap();
    assert!(!unchanged.1);
    let renamed = store
        .update_project(&project.id, Some("Renamed".to_owned()), None, None)
        .await
        .unwrap()
        .unwrap();
    assert!(renamed.1);
    assert_eq!(renamed.0.name, "Renamed");
    let other = store
        .create_project(
            "Other".to_owned(),
            Vec::new(),
            BTreeMap::new(),
            &[],
            "state:project-other",
        )
        .await
        .unwrap()
        .project;
    assert_eq!(other.position, 1);
    assert_eq!(
        store
            .move_project(&other.id, Some(&project.id))
            .await
            .unwrap(),
        Some(true)
    );
    let ordered = store
        .list_projects(None, 10, ProjectSortKey::Position, SortDirection::Asc)
        .await
        .unwrap();
    assert_eq!(ordered.projects[0].id, other.id);
    assert_eq!(ordered.projects[1].id, project.id);
    assert!(
        store
            .move_project(&other.id, Some(&other.id))
            .await
            .is_err()
    );

    threads
        .archive_thread(ArchiveThreadParams {
            thread_id: archived,
        })
        .await
        .unwrap();
    threads
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id: active,
            patch: ThreadMetadataPatch {
                name: Some(Some("active".to_owned())),
                ..ThreadMetadataPatch::default()
            },
            include_archived: false,
        })
        .await
        .unwrap();
    assert!(
        store
            .get_project(&project.id)
            .await
            .unwrap()
            .unwrap()
            .recency_at_ms
            .is_some()
    );
    let (affected_active, affected_archived) =
        store.delete_project(&project.id).await.unwrap().unwrap();
    assert_eq!(affected_active, vec![active.to_string()]);
    assert_eq!(affected_archived, vec![archived.to_string()]);
    assert!(!store.thread_has_project(active, None).await.unwrap());
    assert!(!store.thread_has_project(archived, None).await.unwrap());
    assert!(store.get_project(&project.id).await.unwrap().is_none());
    assert!(
        store
            .get_project_by_idempotency_key("state:project-lifecycle")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn project_list_recency_cursor_and_stale_checkpoint_replay() {
    let backend = backend();
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let store = KogwistarProjectStore::new(backend.clone(), "workspace-a");
    let thread = thread_id(722);
    threads
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    let mut ids = Vec::new();
    for (index, name) in ["A", "B", "C"].into_iter().enumerate() {
        let project = store
            .create_project(
                name.to_owned(),
                Vec::new(),
                BTreeMap::new(),
                &[],
                &format!("state:project-{name}"),
            )
            .await
            .unwrap()
            .project;
        assert_eq!(project.position, index as i64);
        ids.push(project.id);
    }
    let first = store
        .list_projects(None, 2, ProjectSortKey::Position, SortDirection::Asc)
        .await
        .unwrap();
    assert_eq!(first.projects.len(), 2);
    let second = store
        .list_projects(
            first.next_cursor.as_deref(),
            2,
            ProjectSortKey::Position,
            SortDirection::Asc,
        )
        .await
        .unwrap();
    assert_eq!(second.projects.len(), 1);
    assert_eq!(second.projects[0].id, ids[2]);

    store
        .set_thread_project(&thread.to_string(), Some(&ids[1]))
        .await
        .unwrap();
    let mut recency_ids = Vec::new();
    let mut cursor = None;
    for _ in 0..3 {
        let page = store
            .list_projects(
                cursor.as_deref(),
                1,
                ProjectSortKey::RecencyAt,
                SortDirection::Asc,
            )
            .await
            .unwrap();
        recency_ids.push(page.projects[0].id.clone());
        cursor = page.next_cursor;
    }
    assert_eq!(
        recency_ids,
        vec![ids[0].clone(), ids[2].clone(), ids[1].clone()]
    );
    assert!(cursor.is_none());
    assert!(
        store
            .list_projects(
                Some("malformed"),
                1,
                ProjectSortKey::Position,
                SortDirection::Asc,
            )
            .await
            .is_err()
    );

    let namespace = "codex.projects:workspace-a";
    let checkpoint = backend
        .named_projection(namespace, "registry")
        .await
        .unwrap()
        .unwrap();
    backend
        .replace_named_projection(
            namespace,
            "registry",
            NamedProjectionWrite {
                payload: checkpoint.payload,
                last_authoritative_seq: 0,
                last_materialized_seq: 0,
                projection_schema_version: 1,
                materialization_status: "materialized".to_owned(),
            },
        )
        .await
        .unwrap();
    let recovered = store.get_project(&ids[1]).await.unwrap().unwrap();
    backend
        .clear_named_projection(namespace, "registry")
        .await
        .unwrap();
    let replayed = store.get_project(&ids[1]).await.unwrap().unwrap();
    assert_eq!(replayed, recovered);
    store.rebuild_project_projection().await.unwrap();
    assert!(store.checkpoint_seq().await.unwrap().is_some());
}
