mod common;

use std::sync::Arc;

use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_rollout::{ResponseItemEnvelope, RolloutItem};
use codex_thread_store::{
    AppendThreadItemsParams, LoadThreadHistoryParams, ReadThreadParams, ResumeThreadParams,
    ThreadMetadataPatch, ThreadStore, ThreadStoreError, UpdateThreadMetadataParams,
};
use kogwistar_codex::KogwistarThreadStore;
use kogwistar_store::{GraphMutationStore, GraphProjectionRead, GraphScope, MetadataFilter};

use common::{backend, create_thread_params, thread_id};

#[tokio::test]
async fn create_append_resume_and_read_round_trip_raw_items() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(100);
    let created = create_thread_params(thread);
    store.create_thread(created.clone()).await.unwrap();

    let dynamic = RolloutItem::DynamicToolsUpdated {
        thread_id: thread,
        tools: Vec::new(),
    };
    let filtered = RolloutItem::ResponseItem(ResponseItemEnvelope {
        item: ResponseItem::Other,
        metadata: None,
    });
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![dynamic.clone(), filtered],
        })
        .await
        .unwrap();

    let history = store
        .load_history(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap();
    assert_eq!(history.items.len(), 2);
    assert!(matches!(history.items[0], RolloutItem::SessionMeta(_)));
    assert_eq!(
        serde_json::to_value(&history.items[1]).unwrap(),
        serde_json::to_value(dynamic).unwrap()
    );
    assert_eq!(history.revision.as_deref(), Some("1"));

    let resumed = store
        .resume_thread(ResumeThreadParams {
            thread_id: thread,
            rollout_path: None,
            history: None,
            history_revision: None,
            include_archived: false,
            metadata: created.metadata.clone(),
        })
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(resumed.as_slice()).unwrap(),
        serde_json::to_value(&history.items).unwrap()
    );

    let read = store
        .read_thread(ReadThreadParams {
            thread_id: thread,
            include_archived: false,
            include_history: true,
        })
        .await
        .unwrap();
    assert_eq!(read.model_provider, "kogwistar-test-provider");
    assert_eq!(read.cwd, created.metadata.cwd.unwrap());
    assert_eq!(read.history.unwrap().items.len(), 2);
}

#[tokio::test]
async fn create_persists_parent_and_fork_as_kogwistar_edges() {
    let backend = backend();
    let store = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let parent = thread_id(110);
    let fork = thread_id(111);
    let child = thread_id(112);
    let mut created = create_thread_params(child);
    created.parent_thread_id = Some(parent);
    created.forked_from_id = Some(fork);
    store.create_thread(created).await.unwrap();

    let edges = backend
        .graph_projection_records(GraphProjectionRead {
            scope: GraphScope {
                namespace: "codex".to_owned(),
                workspace_id: Some("workspace-a".to_owned()),
                graph_space: Some("codex".to_owned()),
            },
            table: "gke_edges".to_owned(),
            ids: None,
            metadata: MetadataFilter::default(),
            limit: 100,
        })
        .await
        .unwrap();
    let mut kinds = edges
        .into_iter()
        .filter_map(|edge| {
            edge.metadata
                .get("codex_kind")
                .and_then(|value| value.as_str())
                .map(str::to_owned)
        })
        .collect::<Vec<_>>();
    kinds.sort();
    assert_eq!(
        kinds,
        vec!["codex.thread.forked_from", "codex.thread.parent"]
    );
}

#[tokio::test]
async fn cloned_stores_preserve_atomic_append_order_and_missing_threads_fail() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(120);
    store
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    let initial_revision = store
        .load_history(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap()
        .revision;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: Vec::new(),
        })
        .await
        .unwrap();

    let mut tasks = Vec::new();
    for _ in 0..8 {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            store
                .append_items(AppendThreadItemsParams {
                    thread_id: thread,
                    items: vec![RolloutItem::DynamicToolsUpdated {
                        thread_id: thread,
                        tools: Vec::new(),
                    }],
                })
                .await
        }));
    }
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    let history = store
        .load_history(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap();
    assert_eq!(history.items.len(), 9);
    assert_ne!(history.revision, initial_revision);

    let missing = store
        .append_items(AppendThreadItemsParams {
            thread_id: thread_id(121),
            items: vec![RolloutItem::DynamicToolsUpdated {
                thread_id: thread_id(121),
                tools: Vec::new(),
            }],
        })
        .await
        .unwrap_err();
    assert!(matches!(missing, ThreadStoreError::ThreadNotFound { .. }));
}

#[tokio::test]
async fn unimplemented_thread_operations_fail_closed() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(130);
    let mut paginated = create_thread_params(thread);
    paginated.history_mode = ThreadHistoryMode::Paginated;
    assert!(matches!(
        store.create_thread(paginated).await.unwrap_err(),
        ThreadStoreError::Unsupported {
            operation: "paginated_threads"
        }
    ));

    let created = create_thread_params(thread);
    store.create_thread(created.clone()).await.unwrap();
    let supplied_history = store
        .resume_thread(ResumeThreadParams {
            thread_id: thread,
            rollout_path: None,
            history: Some(Arc::new(Vec::new())),
            history_revision: None,
            include_archived: false,
            metadata: created.metadata,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        supplied_history,
        ThreadStoreError::Unsupported {
            operation: "resume_with_supplied_history"
        }
    ));
    let metadata_update = store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id: thread,
            patch: ThreadMetadataPatch::default(),
            include_archived: false,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        metadata_update,
        ThreadStoreError::Unsupported {
            operation: "update_thread_metadata"
        }
    ));
}
