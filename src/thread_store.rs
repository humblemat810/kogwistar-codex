use std::any::Any;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use codex_protocol::ThreadId;
use codex_protocol::models::PermissionProfile;
use codex_protocol::protocol::{
    AskForApproval, SessionContextWindow, SessionMeta, SessionMetaLine, ThreadHistoryMode,
    ThreadMemoryMode,
};
use codex_rollout::{RolloutItem, into_persisted_rollout_items};
use codex_state::SessionModelIdStore;
use codex_thread_store::{
    AppendThreadItemsParams, ArchiveThreadParams, CreateThreadParams, DeleteThreadParams,
    ListThreadsParams, LoadThreadHistoryParams, PersistContext, ReadThreadByRolloutPathParams,
    ReadThreadParams, ResumeThreadParams, StoredThread, StoredThreadHistory, ThreadPage,
    ThreadStore, ThreadStoreError, ThreadStoreFuture, ThreadStoreResult,
    UpdateThreadMetadataParams,
};
use kogwistar_store::{GraphMutation, GraphMutationStore, GraphRecord, GraphScope, StoreError};
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::store::{NODES_TABLE, is_tombstoned, metadata, mutation, read_records, scope};

const THREAD_KIND: &str = "codex.thread";
const THREAD_ITEM_KIND: &str = "codex.thread_item";
const PARENT_EDGE_KIND: &str = "codex.thread.parent";
const FORK_EDGE_KIND: &str = "codex.thread.forked_from";

pub struct KogwistarThreadStore<S> {
    store: Arc<S>,
    scope: GraphScope,
    operation_lock: Arc<Mutex<()>>,
}

impl<S> Clone for KogwistarThreadStore<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            scope: self.scope.clone(),
            operation_lock: Arc::clone(&self.operation_lock),
        }
    }
}

impl<S> KogwistarThreadStore<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            scope: scope(&workspace_id.into()),
            operation_lock: Arc::new(Mutex::new(())),
        }
    }
}

impl<S: GraphMutationStore> KogwistarThreadStore<S> {
    async fn thread_record(&self, thread_id: ThreadId) -> ThreadStoreResult<GraphRecord> {
        let record_id = thread_record_id(thread_id);
        let records = read_records(
            self.store.as_ref(),
            &self.scope,
            NODES_TABLE,
            Some(vec![record_id]),
        )
        .await
        .map_err(internal_error)?;
        records
            .into_iter()
            .find(|record| {
                !is_tombstoned(record)
                    && record.metadata.get("codex_kind").and_then(Value::as_str)
                        == Some(THREAD_KIND)
            })
            .ok_or(ThreadStoreError::ThreadNotFound { thread_id })
    }

    async fn create_params(&self, thread_id: ThreadId) -> ThreadStoreResult<CreateThreadParams> {
        let record = self.thread_record(thread_id).await?;
        let document = record
            .document
            .as_deref()
            .ok_or_else(|| ThreadStoreError::Internal {
                message: format!("thread {thread_id} has no creation document"),
            })?;
        serde_json::from_str(document).map_err(|error| ThreadStoreError::Internal {
            message: format!("thread {thread_id} creation document is invalid: {error}"),
        })
    }

    async fn history(&self, thread_id: ThreadId) -> ThreadStoreResult<Vec<RolloutItem>> {
        self.thread_record(thread_id).await?;
        let records = read_records(self.store.as_ref(), &self.scope, NODES_TABLE, None)
            .await
            .map_err(internal_error)?;
        let mut item_records = records
            .into_iter()
            .filter(|record| {
                !is_tombstoned(record)
                    && record.metadata.get("codex_kind").and_then(Value::as_str)
                        == Some(THREAD_ITEM_KIND)
                    && string_metadata(record, "thread_id").as_deref()
                        == Some(thread_id.to_string().as_str())
            })
            .collect::<Vec<_>>();
        item_records.sort_by_key(|record| integer_metadata(record, "ordinal"));
        item_records
            .into_iter()
            .map(|record| {
                let document =
                    record
                        .document
                        .as_deref()
                        .ok_or_else(|| ThreadStoreError::Internal {
                            message: format!("thread item {} has no document", record.id),
                        })?;
                serde_json::from_str(document).map_err(|error| ThreadStoreError::Internal {
                    message: format!("thread item {} is invalid: {error}", record.id),
                })
            })
            .collect()
    }

    async fn stored_history(
        &self,
        params: LoadThreadHistoryParams,
    ) -> ThreadStoreResult<StoredThreadHistory> {
        let record = self.thread_record(params.thread_id).await?;
        if !params.include_archived && record.metadata.contains_key("archived_at") {
            return Err(ThreadStoreError::ThreadNotFound {
                thread_id: params.thread_id,
            });
        }
        let revision = integer_metadata(&record, "revision").to_string();
        Ok(StoredThreadHistory {
            thread_id: params.thread_id,
            items: self.history(params.thread_id).await?,
            revision: Some(revision),
        })
    }

    async fn stored_thread(&self, params: ReadThreadParams) -> ThreadStoreResult<StoredThread> {
        let record = self.thread_record(params.thread_id).await?;
        let created = self.create_params(params.thread_id).await?;
        let history = if params.include_history {
            Some(
                self.stored_history(LoadThreadHistoryParams {
                    thread_id: params.thread_id,
                    include_archived: params.include_archived,
                })
                .await?,
            )
        } else {
            None
        };
        Ok(StoredThread {
            creator_user_id: created.creator_user_id.clone(),
            creator_account_id: created.creator_account_id.clone(),
            originator: (!created.originator.is_empty()).then(|| created.originator.clone()),
            thread_id: params.thread_id,
            extra_config: created.extra_config.clone(),
            rollout_path: None,
            forked_from_id: created.forked_from_id,
            attached_to_thread_id: created.forked_from_id.filter(|_| created.attached_thread),
            parent_thread_id: created.parent_thread_id,
            preview: String::new(),
            name: None,
            model_provider: created.metadata.model_provider.clone(),
            model: None,
            reasoning_effort: None,
            created_at: timestamp_metadata(&record, "created_at")?,
            updated_at: timestamp_metadata(&record, "updated_at")?,
            recency_at: timestamp_metadata(&record, "updated_at")?,
            archived_at: None,
            section: None,
            section_position: None,
            section_entered_at: None,
            project_id: None,
            daybreak_enabled: None,
            cwd: created.metadata.cwd.clone().unwrap_or_default(),
            cli_version: String::new(),
            source: created.source.clone(),
            history_mode: created.history_mode,
            thread_source: created.thread_source.clone(),
            agent_nickname: created.source.get_nickname(),
            agent_role: created.source.get_agent_role(),
            agent_path: created.source.get_agent_path().map(Into::into),
            git_info: None,
            approval_mode: AskForApproval::Never,
            permission_profile: PermissionProfile::read_only(),
            token_usage: None,
            first_user_message: None,
            history,
        })
    }

    async fn apply(&self, mutations: Vec<GraphMutation>) -> ThreadStoreResult<()> {
        self.store
            .apply_graph_mutations_atomic(mutations)
            .await
            .map_err(internal_error)?;
        Ok(())
    }
}

impl<S: GraphMutationStore + 'static> ThreadStore for KogwistarThreadStore<S> {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn model_ids(&self) -> ThreadStoreResult<Arc<dyn SessionModelIdStore>> {
        Err(ThreadStoreError::Unsupported {
            operation: "model_ids",
        })
    }

    fn create_thread(&self, params: CreateThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            if params.history_mode != ThreadHistoryMode::Legacy {
                return Err(ThreadStoreError::Unsupported {
                    operation: "paginated_threads",
                });
            }
            let _guard = self.operation_lock.lock().await;
            match self.thread_record(params.thread_id).await {
                Ok(_) => {
                    return Err(ThreadStoreError::Conflict {
                        message: format!("thread {} already exists", params.thread_id),
                    });
                }
                Err(ThreadStoreError::ThreadNotFound { .. }) => {}
                Err(error) => return Err(error),
            }
            let timestamp = Utc::now();
            let session_meta = session_meta_from_create(&params, timestamp);
            let thread_record = GraphRecord {
                id: thread_record_id(params.thread_id),
                document: Some(serde_json::to_string(&params).map_err(json_error)?),
                metadata: metadata([
                    ("codex_kind".to_owned(), json!(THREAD_KIND)),
                    ("thread_id".to_owned(), json!(params.thread_id.to_string())),
                    ("revision".to_owned(), json!(0)),
                    ("created_at".to_owned(), json!(timestamp.to_rfc3339())),
                    ("updated_at".to_owned(), json!(timestamp.to_rfc3339())),
                ]),
                embedding: None,
            };
            let meta_item = RolloutItem::SessionMeta(Box::new(SessionMetaLine {
                meta: session_meta,
                git: None,
            }));
            let mut mutations = vec![
                mutation(&self.scope, "node", "REPLACE", thread_record),
                mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    thread_item_record(params.thread_id, 0, &meta_item)?,
                ),
            ];
            if let Some(parent_thread_id) = params.parent_thread_id {
                mutations.push(mutation(
                    &self.scope,
                    "edge",
                    "REPLACE",
                    lineage_edge(PARENT_EDGE_KIND, parent_thread_id, params.thread_id),
                ));
            }
            if let Some(forked_from_id) = params.forked_from_id {
                mutations.push(mutation(
                    &self.scope,
                    "edge",
                    "REPLACE",
                    lineage_edge(FORK_EDGE_KIND, forked_from_id, params.thread_id),
                ));
            }
            self.apply(mutations).await
        })
    }

    fn resume_thread(
        &self,
        params: ResumeThreadParams,
    ) -> ThreadStoreFuture<'_, Arc<Vec<RolloutItem>>> {
        Box::pin(async move {
            if params.history.is_some() {
                return Err(ThreadStoreError::Unsupported {
                    operation: "resume_with_supplied_history",
                });
            }
            if params.rollout_path.is_some() {
                return Err(ThreadStoreError::Unsupported {
                    operation: "resume_with_rollout_path",
                });
            }
            Ok(Arc::new(
                self.stored_history(LoadThreadHistoryParams {
                    thread_id: params.thread_id,
                    include_archived: params.include_archived,
                })
                .await?
                .items,
            ))
        })
    }

    fn append_items(&self, params: AppendThreadItemsParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            if params.items.is_empty() {
                return Ok(());
            }
            let _guard = self.operation_lock.lock().await;
            let created = self.create_params(params.thread_id).await?;
            let history = self.history(params.thread_id).await?;
            let mut persisted = into_persisted_rollout_items(params.items, created.history_mode);
            if persisted.is_empty() {
                return Ok(());
            }
            if persisted
                .iter()
                .any(|item| matches!(item, RolloutItem::Compacted(_)))
            {
                codex_rollout::stamp_item_ordinals(
                    codex_rollout::next_model_id_ordinals(&history).0,
                    &mut persisted,
                );
            }
            let first_ordinal = history.len() as u64;
            let mut mutations = persisted
                .iter()
                .enumerate()
                .map(|(index, item)| {
                    thread_item_record(params.thread_id, first_ordinal + index as u64, item)
                        .map(|record| mutation(&self.scope, "node", "REPLACE", record))
                })
                .collect::<ThreadStoreResult<Vec<_>>>()?;
            let mut thread_record = self.thread_record(params.thread_id).await?;
            let revision = integer_metadata(&thread_record, "revision") + 1;
            thread_record
                .metadata
                .insert("revision".to_owned(), Value::Number(revision.into()));
            thread_record.metadata.insert(
                "updated_at".to_owned(),
                Value::String(Utc::now().to_rfc3339()),
            );
            mutations.push(mutation(&self.scope, "node", "REPLACE", thread_record));
            self.apply(mutations).await
        })
    }

    fn persist_thread(
        &self,
        thread_id: ThreadId,
        _context: PersistContext,
    ) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move { self.thread_record(thread_id).await.map(|_| ()) })
    }

    fn flush_thread(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move { self.thread_record(thread_id).await.map(|_| ()) })
    }

    fn shutdown_thread(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move { self.thread_record(thread_id).await.map(|_| ()) })
    }

    fn discard_thread(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move { self.thread_record(thread_id).await.map(|_| ()) })
    }

    fn load_history(
        &self,
        params: LoadThreadHistoryParams,
    ) -> ThreadStoreFuture<'_, StoredThreadHistory> {
        Box::pin(async move { self.stored_history(params).await })
    }

    fn read_thread(&self, params: ReadThreadParams) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(async move { self.stored_thread(params).await })
    }

    fn read_thread_by_rollout_path(
        &self,
        _params: ReadThreadByRolloutPathParams,
    ) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(async {
            Err(ThreadStoreError::Unsupported {
                operation: "read_thread_by_rollout_path",
            })
        })
    }

    fn list_threads(&self, _params: ListThreadsParams) -> ThreadStoreFuture<'_, ThreadPage> {
        Box::pin(async {
            Err(ThreadStoreError::Unsupported {
                operation: "list_threads",
            })
        })
    }

    fn update_thread_metadata(
        &self,
        _params: UpdateThreadMetadataParams,
    ) -> ThreadStoreFuture<'_, Option<StoredThread>> {
        Box::pin(async {
            Err(ThreadStoreError::Unsupported {
                operation: "update_thread_metadata",
            })
        })
    }

    fn archive_thread(&self, _params: ArchiveThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async {
            Err(ThreadStoreError::Unsupported {
                operation: "archive_thread",
            })
        })
    }

    fn unarchive_thread(
        &self,
        _params: ArchiveThreadParams,
    ) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(async {
            Err(ThreadStoreError::Unsupported {
                operation: "unarchive_thread",
            })
        })
    }

    fn delete_thread(&self, _params: DeleteThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async {
            Err(ThreadStoreError::Unsupported {
                operation: "delete_thread",
            })
        })
    }
}

fn session_meta_from_create(params: &CreateThreadParams, timestamp: DateTime<Utc>) -> SessionMeta {
    SessionMeta {
        attached_thread: params.attached_thread,
        session_id: params.session_id,
        id: params.thread_id,
        forked_from_id: params.forked_from_id,
        parent_thread_id: params.parent_thread_id,
        timestamp: timestamp.to_rfc3339(),
        cwd: params.metadata.cwd.clone().unwrap_or_default(),
        runtime_workspace_roots: params
            .runtime_workspace_roots
            .as_ref()
            .map(|roots| roots.iter().map(|root| root.to_path_buf()).collect()),
        agent_nickname: params.source.get_nickname(),
        agent_role: params.source.get_agent_role(),
        agent_path: params.source.get_agent_path().map(Into::into),
        originator: params.originator.clone(),
        creator_user_id: params.creator_user_id.clone(),
        creator_account_id: params.creator_account_id.clone(),
        source: params.source.clone(),
        thread_source: params.thread_source.clone(),
        model_provider: Some(params.metadata.model_provider.clone()),
        base_instructions: Some(params.base_instructions.clone()),
        dynamic_tools: (!params.dynamic_tools.is_empty()).then(|| params.dynamic_tools.clone()),
        selected_capability_roots: params.selected_capability_roots.clone(),
        memory_mode: matches!(params.metadata.memory_mode, ThreadMemoryMode::Disabled)
            .then_some("disabled".to_owned()),
        history_mode: params.history_mode,
        history_base: params.history_base,
        subagent_history_start_ordinal: params.subagent_history_start_ordinal,
        multi_agent_version: params.multi_agent_version,
        context_window: Some(SessionContextWindow::new(params.initial_window_id.clone())),
        ..SessionMeta::default()
    }
}

fn thread_item_record(
    thread_id: ThreadId,
    ordinal: u64,
    item: &RolloutItem,
) -> ThreadStoreResult<GraphRecord> {
    Ok(GraphRecord {
        id: format!("codex.thread_item:{thread_id}:{ordinal:020}"),
        document: Some(serde_json::to_string(item).map_err(json_error)?),
        metadata: metadata([
            ("codex_kind".to_owned(), json!(THREAD_ITEM_KIND)),
            ("thread_id".to_owned(), json!(thread_id.to_string())),
            ("ordinal".to_owned(), json!(ordinal)),
        ]),
        embedding: None,
    })
}

fn lineage_edge(kind: &str, source_thread_id: ThreadId, target_thread_id: ThreadId) -> GraphRecord {
    GraphRecord {
        id: format!("{kind}:{target_thread_id}"),
        document: None,
        metadata: metadata([
            ("codex_kind".to_owned(), json!(kind)),
            (
                "parent_thread_id".to_owned(),
                json!(source_thread_id.to_string()),
            ),
            (
                "child_thread_id".to_owned(),
                json!(target_thread_id.to_string()),
            ),
            (
                "source_node_id".to_owned(),
                json!(thread_record_id(source_thread_id)),
            ),
            (
                "target_node_id".to_owned(),
                json!(thread_record_id(target_thread_id)),
            ),
        ]),
        embedding: None,
    }
}

fn thread_record_id(thread_id: ThreadId) -> String {
    format!("codex.thread:{thread_id}")
}

fn string_metadata(record: &GraphRecord, key: &str) -> Option<String> {
    record
        .metadata
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn integer_metadata(record: &GraphRecord, key: &str) -> i64 {
    record
        .metadata
        .get(key)
        .and_then(Value::as_i64)
        .unwrap_or_default()
}

fn timestamp_metadata(record: &GraphRecord, key: &str) -> ThreadStoreResult<DateTime<Utc>> {
    let value = string_metadata(record, key).ok_or_else(|| ThreadStoreError::Internal {
        message: format!("graph record {} is missing {key}", record.id),
    })?;
    DateTime::parse_from_rfc3339(&value)
        .map(|timestamp| timestamp.with_timezone(&Utc))
        .map_err(|error| ThreadStoreError::Internal {
            message: format!("graph record {} has invalid {key}: {error}", record.id),
        })
}

fn json_error(error: serde_json::Error) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: error.to_string(),
    }
}

fn internal_error(error: StoreError) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: error.to_string(),
    }
}
