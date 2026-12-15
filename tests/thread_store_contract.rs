mod common;

use std::sync::Arc;

use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_rollout::{ResponseItemEnvelope, RolloutItem};
use codex_thread_store::{
    AppendThreadItemsParams, ArchiveThreadParams, DeleteThreadParams, LoadThreadHistoryParams,
    ReadThreadByRolloutPathParams, ReadThreadParams, ResumeThreadParams, RevertThreadParams,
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
    let revert = store
        .revert_thread(RevertThreadParams {
            thread_id: thread,
            before_turn_id: "turn-1".to_owned(),
            multi_agent_version: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        revert,
        ThreadStoreError::Unsupported {
            operation: "revert_thread"
        }
    ));
    let list_threads = store
        .list_threads(codex_thread_store::ListThreadsParams {
            included_thread_ids: None,
            page_size: 1,
            cursor: None,
            sort_key: codex_thread_store::ThreadSortKey::CreatedAt,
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
        })
        .await
        .unwrap_err();
    assert!(matches!(
        list_threads,
        ThreadStoreError::Unsupported {
            operation: "list_threads"
        }
    ));
}

#[tokio::test]
async fn metadata_patch_merges_and_clears_fields_without_noop_writes() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(140);
    store
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();

    let updated = store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id: thread,
            patch: ThreadMetadataPatch {
                name: Some(Some("renamed thread".to_owned())),
                preview: Some("preview text".to_owned()),
                model_provider: Some("patched-provider".to_owned()),
                first_user_message: Some("hello".to_owned()),
                ..ThreadMetadataPatch::default()
            },
            include_archived: false,
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.name.as_deref(), Some("renamed thread"));
    assert_eq!(updated.preview, "preview text");
    assert_eq!(updated.model_provider, "patched-provider");
    assert_eq!(updated.first_user_message.as_deref(), Some("hello"));

    let noop = store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id: thread,
            patch: ThreadMetadataPatch::default(),
            include_archived: false,
        })
        .await
        .unwrap();
    assert!(noop.is_none());

    let cleared = store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id: thread,
            patch: ThreadMetadataPatch {
                name: Some(None),
                ..ThreadMetadataPatch::default()
            },
            include_archived: false,
        })
        .await
        .unwrap()
        .unwrap();
    assert!(cleared.name.is_none());
    assert_eq!(cleared.preview, "preview text");
}

#[tokio::test]
async fn archive_unarchive_enforces_visibility_and_metadata_eligibility() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(150);
    store
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    store
        .archive_thread(ArchiveThreadParams { thread_id: thread })
        .await
        .unwrap();

    assert!(matches!(
        store
            .read_thread(ReadThreadParams {
                thread_id: thread,
                include_archived: false,
                include_history: false,
            })
            .await
            .unwrap_err(),
        ThreadStoreError::ThreadNotFound { .. }
    ));
    let archived = store
        .read_thread(ReadThreadParams {
            thread_id: thread,
            include_archived: true,
            include_history: false,
        })
        .await
        .unwrap();
    assert!(archived.archived_at.is_some());
    assert!(matches!(
        store
            .update_thread_metadata(UpdateThreadMetadataParams {
                thread_id: thread,
                patch: ThreadMetadataPatch {
                    preview: Some("not allowed".to_owned()),
                    ..ThreadMetadataPatch::default()
                },
                include_archived: false,
            })
            .await
            .unwrap_err(),
        ThreadStoreError::ThreadNotFound { .. }
    ));

    let restored = store
        .unarchive_thread(ArchiveThreadParams { thread_id: thread })
        .await
        .unwrap();
    assert!(restored.archived_at.is_none());
    assert!(
        store
            .read_thread(ReadThreadParams {
                thread_id: thread,
                include_archived: false,
                include_history: false,
            })
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn delete_tombstones_thread_items_and_lineage_edges_atomically() {
    let backend = backend();
    let store = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let thread = thread_id(160);
    let mut created = create_thread_params(thread);
    created.parent_thread_id = Some(thread_id(161));
    created.forked_from_id = Some(thread_id(162));
    store.create_thread(created).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::DynamicToolsUpdated {
                thread_id: thread,
                tools: Vec::new(),
            }],
        })
        .await
        .unwrap();

    store
        .delete_thread(DeleteThreadParams { thread_id: thread })
        .await
        .unwrap();
    assert!(matches!(
        store
            .load_history(LoadThreadHistoryParams {
                thread_id: thread,
                include_archived: true,
            })
            .await
            .unwrap_err(),
        ThreadStoreError::ThreadNotFound { .. }
    ));
    assert!(matches!(
        store
            .delete_thread(DeleteThreadParams { thread_id: thread })
            .await
            .unwrap_err(),
        ThreadStoreError::ThreadNotFound { .. }
    ));

    for table in ["gke_nodes", "gke_edges"] {
        let records = backend
            .graph_projection_records(GraphProjectionRead {
                scope: GraphScope {
                    namespace: "codex".to_owned(),
                    workspace_id: Some("workspace-a".to_owned()),
                    graph_space: Some("codex".to_owned()),
                },
                table: table.to_owned(),
                ids: None,
                metadata: MetadataFilter::default(),
                limit: 100,
            })
            .await
            .unwrap();
        let owned = records
            .into_iter()
            .filter(|record| {
                record
                    .metadata
                    .get("thread_id")
                    .and_then(|value| value.as_str())
                    == Some(thread.to_string().as_str())
                    || record
                        .metadata
                        .get("child_thread_id")
                        .and_then(|value| value.as_str())
                        == Some(thread.to_string().as_str())
            })
            .collect::<Vec<_>>();
        assert!(!owned.is_empty());
        assert!(owned.iter().all(|record| {
            record
                .metadata
                .get("lifecycle_status")
                .and_then(|value| value.as_str())
                == Some("tombstoned")
        }));
    }
}

#[tokio::test]
async fn canonical_resume_snapshot_refreshes_from_authoritative_history() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(300);
    let created = create_thread_params(thread);
    store.create_thread(created.clone()).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::DynamicToolsUpdated {
                thread_id: thread,
                tools: Vec::new(),
            }],
        })
        .await
        .unwrap();
    let snapshot = store
        .load_history(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::DynamicToolsUpdated {
                thread_id: thread,
                tools: Vec::new(),
            }],
        })
        .await
        .unwrap();

    let resumed = store
        .resume_thread(ResumeThreadParams {
            thread_id: thread,
            rollout_path: None,
            history: Some(Arc::new(snapshot.items.clone())),
            history_revision: snapshot.revision,
            include_archived: false,
            metadata: created.metadata,
        })
        .await
        .unwrap();
    assert_eq!(resumed.len(), 3);
}

#[tokio::test]
async fn explicit_resume_history_replaces_existing_items() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(310);
    let created = create_thread_params(thread);
    store.create_thread(created.clone()).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::DynamicToolsUpdated {
                thread_id: thread,
                tools: Vec::new(),
            }],
        })
        .await
        .unwrap();

    let resumed = store
        .resume_thread(ResumeThreadParams {
            thread_id: thread,
            rollout_path: None,
            history: Some(Arc::new(Vec::new())),
            history_revision: None,
            include_archived: false,
            metadata: created.metadata,
        })
        .await
        .unwrap();
    assert!(resumed.is_empty());
    let current = store
        .load_history(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap();
    assert!(current.items.is_empty());
}

#[tokio::test]
async fn rollout_path_latest_context_and_revision_support_recovery() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(320);
    let created = create_thread_params(thread);
    store.create_thread(created.clone()).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::DynamicToolsUpdated {
                thread_id: thread,
                tools: Vec::new(),
            }],
        })
        .await
        .unwrap();
    let rollout_path = std::path::PathBuf::from("rollouts/recovery.jsonl");
    store
        .resume_thread(ResumeThreadParams {
            thread_id: thread,
            rollout_path: Some(rollout_path.clone()),
            history: None,
            history_revision: None,
            include_archived: false,
            metadata: created.metadata,
        })
        .await
        .unwrap();

    let recovered = store
        .read_thread_by_rollout_path(ReadThreadByRolloutPathParams {
            rollout_path,
            include_archived: false,
            include_history: true,
        })
        .await
        .unwrap();
    assert_eq!(recovered.history.as_ref().unwrap().items.len(), 2);
    let latest = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap();
    assert_eq!(latest.items.len(), 2);
    let revision = latest.revision.unwrap();
    assert!(
        store
            .is_model_context_current(
                LoadThreadHistoryParams {
                    thread_id: thread,
                    include_archived: false,
                },
                revision,
            )
            .await
            .unwrap()
    );
    assert!(
        !store
            .is_model_context_current(
                LoadThreadHistoryParams {
                    thread_id: thread,
                    include_archived: false,
                },
                "stale".to_owned(),
            )
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn resume_import_without_canonical_thread_fails_closed() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(330);
    let created = create_thread_params(thread);
    let error = store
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
    assert!(matches!(error, ThreadStoreError::ThreadNotFound { .. }));
}
