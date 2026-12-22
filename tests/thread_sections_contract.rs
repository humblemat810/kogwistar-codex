mod common;

use std::sync::Arc;

use codex_protocol::ThreadId;
use codex_state::{
    PINNED_THREAD_SECTION_ID, PINNED_THREAD_SECTION_NAME, ThreadSection, ThreadSectionAppearance,
};
use codex_thread_store::{ListThreadsParams, ReadThreadParams, ThreadSortKey, ThreadStore};
use kogwistar_codex::{KogwistarThreadSections, KogwistarThreadStore};
use kogwistar_store::{
    GraphMutation, GraphMutationStore, GraphProjectionPageRead, GraphProjectionRead, GraphRecord,
    GraphScope, MetadataFilter,
};
use kogwistar_store_memory::InMemoryStore;
use serde_json::json;
use uuid::Uuid;

use common::{backend, create_thread_params, thread_id};

fn appearance(icon: &str, color: &str) -> ThreadSectionAppearance {
    ThreadSectionAppearance {
        icon: Some(icon.to_owned()),
        color: Some(color.to_owned()),
    }
}

fn workspace_scope() -> GraphScope {
    GraphScope {
        namespace: "codex".to_owned(),
        workspace_id: Some("workspace-a".to_owned()),
        graph_space: Some("codex".to_owned()),
    }
}

async fn read_thread_record(store: &Arc<InMemoryStore>, thread: ThreadId) -> GraphRecord {
    let page = store
        .graph_projection_page(GraphProjectionPageRead {
            read: GraphProjectionRead {
                scope: workspace_scope(),
                table: "gke_nodes".to_owned(),
                ids: Some(vec![format!("codex.thread:{thread}")]),
                metadata: MetadataFilter::default(),
                limit: 1,
            },
            after_id: None,
        })
        .await
        .unwrap();
    page.into_iter().next().expect("thread record must exist")
}

fn replace_mutation(record: GraphRecord) -> GraphMutation {
    GraphMutation {
        scope: workspace_scope(),
        table: "gke_nodes".to_owned(),
        entity_kind: "node".to_owned(),
        event_id: Uuid::new_v4().to_string(),
        op: "REPLACE".to_owned(),
        payload: json!({
            "id": record.id,
            "document": record.document,
            "metadata": record.metadata,
        }),
        embedding_dim: record.embedding.as_ref().map_or(0, Vec::len),
        record,
    }
}

/// Mirrors the vendor tests seeding dense SQLite positions directly: the gap
/// algorithm only renumbers when persisted ranks are dense.
async fn force_dense_positions(
    store: &Arc<InMemoryStore>,
    section: &str,
    positions: &[(ThreadId, i64)],
) {
    let mut mutations = Vec::new();
    for (thread, position) in positions {
        let mut record = read_thread_record(store, *thread).await;
        record
            .metadata
            .insert("thread_section_id".to_owned(), json!(section));
        record
            .metadata
            .insert("section_position".to_owned(), json!(position));
        record.metadata.remove("section_entered_at");
        mutations.push(replace_mutation(record));
    }
    store.apply_graph_mutations_atomic(mutations).await.unwrap();
}

fn list_params() -> ListThreadsParams {
    ListThreadsParams {
        included_thread_ids: None,
        page_size: 50,
        cursor: None,
        sort_key: ThreadSortKey::CreatedAt,
        sort_direction: codex_thread_store::SortDirection::Asc,
        allowed_sources: Vec::new(),
        model_providers: None,
        cwd_filters: None,
        section: None,
        project_id: None,
        archived: false,
        search_term: None,
        relation_filter: None,
        use_state_db_only: false,
    }
}

async fn read_stored(
    store: &KogwistarThreadStore<InMemoryStore>,
    thread: ThreadId,
) -> codex_thread_store::StoredThread {
    store
        .read_thread(ReadThreadParams {
            thread_id: thread,
            include_archived: true,
            include_history: false,
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn thread_sections_crud_pagination_and_pinned_identities_match_codex() {
    let backend = backend();
    let sections = KogwistarThreadSections::new(backend.clone(), "workspace-a");

    let created = sections
        .create_thread_section("Research", Some(appearance("folder", "purple")))
        .await
        .unwrap();
    assert_eq!(Uuid::parse_str(&created.id).unwrap().get_version_num(), 7);
    assert_eq!(created.name, "Research");
    assert_eq!(created.appearance, Some(appearance("folder", "purple")));
    assert_eq!(
        sections.get_thread_section(&created.id).await.unwrap(),
        Some(created.clone())
    );

    // Rename replaces the name; appearance is three-state (keep/clear/set).
    let renamed = sections
        .rename_thread_section(&created.id, "Research 2", None)
        .await
        .unwrap()
        .expect("created section must rename");
    assert_eq!(renamed.name, "Research 2");
    assert_eq!(renamed.appearance, Some(appearance("folder", "purple")));
    let cleared = sections
        .rename_thread_section(&created.id, "Research 3", Some(None))
        .await
        .unwrap()
        .expect("created section must rename");
    assert_eq!(cleared.appearance, None);
    let restyled = sections
        .rename_thread_section(
            &created.id,
            "Research 4",
            Some(Some(appearance("star", "gold"))),
        )
        .await
        .unwrap()
        .expect("created section must rename");
    assert_eq!(restyled.appearance, Some(appearance("star", "gold")));
    assert!(
        sections
            .rename_thread_section("missing", "Ghost", None)
            .await
            .unwrap()
            .is_none()
    );

    // The built-in pinned section resolves and rejects rename and delete.
    let pinned = sections
        .get_thread_section(PINNED_THREAD_SECTION_ID)
        .await
        .unwrap()
        .expect("pinned section must resolve");
    assert_eq!(pinned.name, PINNED_THREAD_SECTION_NAME);
    assert_eq!(pinned.appearance, None);
    let rename_error = sections
        .rename_thread_section(PINNED_THREAD_SECTION_ID, "Nope", None)
        .await
        .unwrap_err()
        .to_string();
    assert!(rename_error.contains("built-in pinned thread section cannot be renamed"));
    let delete_error = sections
        .delete_thread_section(PINNED_THREAD_SECTION_ID)
        .await
        .unwrap_err()
        .to_string();
    assert!(delete_error.contains("built-in pinned thread section cannot be deleted"));

    // Cursor pagination walks stable identifier order with limit clamped to one.
    let alpha = sections.create_thread_section("Alpha", None).await.unwrap();
    let beta = sections.create_thread_section("Beta", None).await.unwrap();
    let gamma = sections.create_thread_section("Gamma", None).await.unwrap();
    let first_page = sections.list_thread_sections(None, 2).await.unwrap();
    assert_eq!(first_page.sections.len(), 2);
    assert!(
        first_page
            .sections
            .windows(2)
            .all(|pair| pair[0].id < pair[1].id)
    );
    let cursor = first_page
        .next_cursor
        .clone()
        .expect("a third section must remain");
    let second_page = sections
        .list_thread_sections(Some(&cursor), 2)
        .await
        .unwrap();
    assert_eq!(second_page.sections.len(), 2);
    assert!(second_page.next_cursor.is_some());
    assert!(
        second_page
            .sections
            .iter()
            .all(|section| section.id > cursor)
    );
    let third_page = sections
        .list_thread_sections(second_page.next_cursor.as_deref(), 2)
        .await
        .unwrap();
    assert_eq!(third_page.sections.len(), 1);
    assert_eq!(third_page.next_cursor, None);
    let all: Vec<ThreadSection> = first_page
        .sections
        .into_iter()
        .chain(second_page.sections)
        .chain(third_page.sections)
        .collect();
    let ids: Vec<&str> = all.iter().map(|section| section.id.as_str()).collect();
    assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
    for expected in [
        &created.id,
        &alpha.id,
        &beta.id,
        &gamma.id,
        PINNED_THREAD_SECTION_ID,
    ] {
        assert!(ids.contains(&expected), "{expected} must be listed");
    }
    let research = all
        .iter()
        .find(|section| section.id == created.id)
        .expect("renamed section must appear in listings");
    assert_eq!(research.name, "Research 4");
    assert_eq!(research.appearance, Some(appearance("star", "gold")));
    let single = sections.list_thread_sections(None, 0).await.unwrap();
    assert_eq!(single.sections.len(), 1);
}

#[tokio::test]
async fn thread_section_moves_use_gap_positions_entry_times_and_validation() {
    let backend = backend();
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let sections = KogwistarThreadSections::new(backend.clone(), "workspace-a");
    let first = thread_id(901);
    let second = thread_id(902);
    let third = thread_id(903);
    let missing = thread_id(904);
    for thread in [first, second, third] {
        threads
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
    }
    let section_a = sections.create_thread_section("A", None).await.unwrap();
    let section_b = sections.create_thread_section("B", None).await.unwrap();

    // Empty batches return an empty map.
    assert!(
        sections
            .get_thread_section_ordering(&[])
            .await
            .unwrap()
            .is_empty()
    );

    // Appends use the one-million gap and stamp the entry time.
    assert!(
        sections
            .move_thread_to_section(first, Some(&section_a.id), None)
            .await
            .unwrap()
    );
    let ordering = sections
        .get_thread_section_ordering(&[first])
        .await
        .unwrap();
    let (first_position, first_entered) = *ordering.get(&first).expect("moved thread must appear");
    assert_eq!(first_position, Some(1_000_000));
    let first_entered = first_entered.expect("entry time must be stamped");
    assert!(
        sections
            .move_thread_to_section(second, Some(&section_a.id), None)
            .await
            .unwrap()
    );
    assert!(
        sections
            .move_thread_to_section(third, Some(&section_b.id), None)
            .await
            .unwrap()
    );

    // Inserting before a thread splits the midpoint and preserves entry time.
    let before_move = sections
        .get_thread_section_ordering(&[second])
        .await
        .unwrap()
        .get(&second)
        .copied()
        .expect("member must appear");
    assert_eq!(before_move.0, Some(2_000_000));
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    assert!(
        sections
            .move_thread_to_section(second, Some(&section_a.id), Some(first))
            .await
            .unwrap()
    );
    let ordering = sections
        .get_thread_section_ordering(&[first, second])
        .await
        .unwrap();
    assert_eq!(ordering.get(&first).unwrap().0, Some(1_000_000));
    assert_eq!(ordering.get(&second).unwrap().0, Some(500_000));
    assert_eq!(
        ordering.get(&second).unwrap().1,
        Some(before_move.1.expect("entry time must be stamped")),
        "within-section moves must preserve entry time"
    );

    // Cross-section moves stamp a fresh entry time.
    assert!(
        sections
            .move_thread_to_section(third, Some(&section_a.id), None)
            .await
            .unwrap()
    );
    let ordering = sections
        .get_thread_section_ordering(&[third])
        .await
        .unwrap();
    let (third_position, third_entered) = *ordering.get(&third).expect("moved thread must appear");
    assert_eq!(third_position, Some(2_000_000));
    let third_entered = third_entered.expect("cross-section moves must stamp entry time");
    assert!(third_entered > first_entered);

    // Clearing returns the thread to the unsectioned list.
    assert!(
        sections
            .move_thread_to_section(third, None, None)
            .await
            .unwrap()
    );
    let ordering = sections
        .get_thread_section_ordering(&[third])
        .await
        .unwrap();
    assert_eq!(ordering.get(&third).unwrap(), &(None, None));

    // Rejected combinations fail closed; missing threads report false.
    let error = sections
        .move_thread_to_section(first, None, Some(second))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("before thread cannot be specified without a section"));
    let error = sections
        .move_thread_to_section(first, Some(&section_a.id), Some(first))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("cannot be moved before itself"));
    let error = sections
        .move_thread_to_section(first, Some(&section_a.id), Some(third))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("is not in section"));
    let error = sections
        .move_thread_to_section(first, Some("missing"), None)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("section missing does not exist"));
    assert!(
        !sections
            .move_thread_to_section(missing, Some(&section_a.id), None)
            .await
            .unwrap()
    );
    assert!(
        !sections
            .get_thread_section_ordering(&[missing])
            .await
            .unwrap()
            .contains_key(&missing)
    );

    // Dense persisted ranks are renumbered to gap spacing before insertion.
    force_dense_positions(&backend, &section_a.id, &[(first, 1), (second, 2)]).await;
    let fresh = thread_id(905);
    threads
        .create_thread(create_thread_params(fresh))
        .await
        .unwrap();
    assert!(
        sections
            .move_thread_to_section(fresh, Some(&section_a.id), Some(second))
            .await
            .unwrap()
    );
    let ordering = sections
        .get_thread_section_ordering(&[first, second, fresh])
        .await
        .unwrap();
    assert_eq!(ordering.get(&first).unwrap().0, Some(1_000_000));
    assert_eq!(ordering.get(&second).unwrap().0, Some(2_000_000));
    assert_eq!(ordering.get(&fresh).unwrap().0, Some(1_500_000));
}

#[tokio::test]
async fn section_deletion_clears_membership_and_preserves_threads() {
    let backend = backend();
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let sections = KogwistarThreadSections::new(backend.clone(), "workspace-a");
    let first = thread_id(911);
    let second = thread_id(912);
    let retained = thread_id(913);
    for thread in [first, second, retained] {
        threads
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
    }
    let deleted_section = sections
        .create_thread_section("Research", Some(appearance("folder", "purple")))
        .await
        .unwrap();
    let retained_section = sections
        .create_thread_section("Planning", None)
        .await
        .unwrap();
    for (thread, section) in [
        (first, &deleted_section),
        (second, &deleted_section),
        (retained, &retained_section),
    ] {
        sections
            .move_thread_to_section(thread, Some(&section.id), None)
            .await
            .unwrap();
    }

    assert!(
        sections
            .delete_thread_section(&deleted_section.id)
            .await
            .unwrap()
    );
    assert!(
        sections
            .get_thread_section(&deleted_section.id)
            .await
            .unwrap()
            .is_none()
    );
    for thread in [first, second] {
        let stored = read_stored(&threads, thread).await;
        assert_eq!(
            (
                stored.section,
                stored.section_position,
                stored.section_entered_at
            ),
            (None, None, None),
            "deletion must preserve member threads and clear their ordering"
        );
        let ordering = sections
            .get_thread_section_ordering(&[thread])
            .await
            .unwrap();
        assert_eq!(ordering.get(&thread).unwrap(), &(None, None));
    }
    let retained_thread = read_stored(&threads, retained).await;
    assert_eq!(retained_thread.section, Some(retained_section.clone()));
    assert!(retained_thread.section_position.is_some());
    assert!(retained_thread.section_entered_at.is_some());
    assert!(
        !sections
            .delete_thread_section(&deleted_section.id)
            .await
            .unwrap()
    );

    // Concurrent deletion and membership moves preserve thread invariants.
    let section = sections
        .create_thread_section("Research", None)
        .await
        .unwrap();
    let member = thread_id(914);
    threads
        .create_thread(create_thread_params(member))
        .await
        .unwrap();
    let (deleted, moved) = tokio::join!(
        sections.delete_thread_section(&section.id),
        sections.move_thread_to_section(member, Some(&section.id), None),
    );
    assert!(deleted.unwrap());
    if let Err(error) = moved {
        assert!(error.to_string().contains("does not exist"));
    }
    let stored = read_stored(&threads, member).await;
    assert_eq!(
        (
            stored.section,
            stored.section_position,
            stored.section_entered_at
        ),
        (None, None, None),
        "concurrent section deletion must preserve the thread"
    );
}

#[tokio::test]
async fn thread_listing_reports_persisted_section_metadata() {
    let backend = backend();
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let sections = KogwistarThreadSections::new(backend.clone(), "workspace-a");
    let first = thread_id(921);
    let second = thread_id(922);
    let outsider = thread_id(923);
    for thread in [first, second, outsider] {
        threads
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
    }
    let section = sections
        .create_thread_section("Research", Some(appearance("folder", "purple")))
        .await
        .unwrap();
    sections
        .move_thread_to_section(first, Some(&section.id), None)
        .await
        .unwrap();
    sections
        .move_thread_to_section(second, Some(&section.id), None)
        .await
        .unwrap();

    let stored = read_stored(&threads, first).await;
    assert_eq!(stored.section, Some(section.clone()));
    assert_eq!(stored.section_position, Some(1_000_000));
    assert!(stored.section_entered_at.is_some());
    assert_eq!(read_stored(&threads, outsider).await.section, None);

    // Listings reflect live section identity rather than a membership snapshot.
    sections
        .rename_thread_section(&section.id, "Research HQ", Some(None))
        .await
        .unwrap();
    let stored = read_stored(&threads, first).await;
    assert_eq!(
        stored.section,
        Some(ThreadSection {
            id: section.id.clone(),
            name: "Research HQ".to_owned(),
            appearance: None,
        })
    );

    // The section filter and position sort observe persisted membership.
    let mut params = list_params();
    params.section = Some(Some(section.id.clone()));
    let page = threads.list_threads(params).await.unwrap();
    let ids: Vec<ThreadId> = page.items.iter().map(|thread| thread.thread_id).collect();
    assert_eq!(ids, vec![first, second]);

    let mut params = list_params();
    params.sort_key = ThreadSortKey::SectionPosition;
    let page = threads.list_threads(params.clone()).await.unwrap();
    assert_eq!(
        page.items
            .iter()
            .map(|thread| thread.thread_id)
            .collect::<Vec<_>>(),
        vec![first, second, outsider],
        "unsectioned threads sort last"
    );
    sections
        .move_thread_to_section(second, Some(&section.id), Some(first))
        .await
        .unwrap();
    let page = threads.list_threads(params.clone()).await.unwrap();
    assert_eq!(
        page.items
            .iter()
            .map(|thread| thread.thread_id)
            .collect::<Vec<_>>(),
        vec![second, first, outsider]
    );

    // The pinned section resolves through its synthesized identity.
    sections
        .move_thread_to_section(first, Some(PINNED_THREAD_SECTION_ID), None)
        .await
        .unwrap();
    let stored = read_stored(&threads, first).await;
    assert_eq!(
        stored.section,
        Some(ThreadSection {
            id: PINNED_THREAD_SECTION_ID.to_owned(),
            name: PINNED_THREAD_SECTION_NAME.to_owned(),
            appearance: None,
        })
    );
    assert!(stored.section_position.is_some());
    assert!(stored.section_entered_at.is_some());

    // Deleting the section returns the remaining member to unsectioned.
    sections.delete_thread_section(&section.id).await.unwrap();
    let stored = read_stored(&threads, second).await;
    assert_eq!(
        (
            stored.section,
            stored.section_position,
            stored.section_entered_at
        ),
        (None, None, None)
    );
}
