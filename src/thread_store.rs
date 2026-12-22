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
    ForkBoundary, ItemPage, ListItemsParams, ListThreadsParams, ListTurnsParams,
    LoadThreadHistoryParams, OriginalHistoryRead, OriginalHistoryRequest, PersistContext,
    PrepareForkParams, PreparedFork, ReadThreadByRolloutPathParams, ReadThreadParams,
    ResumeThreadParams, RevertThreadParams, StoredModelContext, StoredThread, StoredThreadHistory,
    ThreadHistoryHead, ThreadMetadataPatch, ThreadPage, ThreadStore, ThreadStoreError,
    ThreadStoreFuture, ThreadStoreResult, TurnPage, UpdateThreadMetadataParams,
};
use kogwistar_store::{GraphMutation, GraphMutationStore, GraphRecord, GraphScope, StoreError};
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::model_id_store::KogwistarSessionModelIdStore;
use crate::store::{
    EDGES_TABLE, NODES_TABLE, is_tombstoned, metadata, mutation, read_records, scope,
};

pub(crate) const THREAD_KIND: &str = "codex.thread";
const THREAD_ITEM_KIND: &str = "codex.thread_item";
const PARENT_EDGE_KIND: &str = "codex.thread.parent";
const FORK_EDGE_KIND: &str = "codex.thread.forked_from";

pub struct KogwistarThreadStore<S> {
    store: Arc<S>,
    scope: GraphScope,
    operation_lock: Arc<Mutex<()>>,
    model_ids: Arc<KogwistarSessionModelIdStore<S>>,
}

impl<S> Clone for KogwistarThreadStore<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            scope: self.scope.clone(),
            operation_lock: Arc::clone(&self.operation_lock),
            model_ids: Arc::clone(&self.model_ids),
        }
    }
}

impl<S> KogwistarThreadStore<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        let workspace_id = workspace_id.into();
        let model_ids = Arc::new(KogwistarSessionModelIdStore::new(
            store.clone(),
            workspace_id.clone(),
        ));
        Self {
            store,
            scope: scope(&workspace_id),
            operation_lock: Arc::new(Mutex::new(())),
            model_ids,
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

    async fn thread_item_records(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<Vec<GraphRecord>> {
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
        Ok(item_records)
    }

    async fn history(&self, thread_id: ThreadId) -> ThreadStoreResult<Vec<RolloutItem>> {
        let rollout_id = self.current_rollout_id(thread_id).await?;
        self.history_for_rollout(thread_id, rollout_id).await
    }

    async fn current_rollout_id(&self, thread_id: ThreadId) -> ThreadStoreResult<ThreadId> {
        let record = self.thread_record(thread_id).await?;
        match string_metadata(&record, "rollout_id") {
            Some(value) => {
                ThreadId::from_string(&value).map_err(|error| ThreadStoreError::Internal {
                    message: format!("invalid rollout id in {}: {error}", record.id),
                })
            }
            None => Ok(thread_id),
        }
    }

    async fn history_for_rollout(
        &self,
        thread_id: ThreadId,
        rollout_id: ThreadId,
    ) -> ThreadStoreResult<Vec<RolloutItem>> {
        let expected_rollout_id = rollout_id.to_string();
        let mut records = self
            .thread_item_records(thread_id)
            .await?
            .into_iter()
            .filter(|record| {
                string_metadata(record, "rollout_id")
                    .or_else(|| string_metadata(record, "thread_id"))
                    .as_deref()
                    == Some(expected_rollout_id.as_str())
            })
            .collect::<Vec<_>>();
        records.sort_by_key(|record| integer_metadata(record, "ordinal"));
        records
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

    async fn thread_id_for_rollout(&self, rollout_id: ThreadId) -> ThreadStoreResult<ThreadId> {
        let expected_rollout_id = rollout_id.to_string();
        let records = read_records(self.store.as_ref(), &self.scope, NODES_TABLE, None)
            .await
            .map_err(internal_error)?;
        let record = records
            .into_iter()
            .find(|record| {
                !is_tombstoned(record)
                    && record.metadata.get("codex_kind").and_then(Value::as_str)
                        == Some(THREAD_ITEM_KIND)
                    && string_metadata(record, "rollout_id")
                        .or_else(|| string_metadata(record, "thread_id"))
                        .as_deref()
                        == Some(expected_rollout_id.as_str())
            })
            .ok_or(ThreadStoreError::ThreadNotFound {
                thread_id: rollout_id,
            })?;
        let owner =
            string_metadata(&record, "thread_id").ok_or_else(|| ThreadStoreError::Internal {
                message: format!("rollout item {} has no owner thread", record.id),
            })?;
        ThreadId::from_string(&owner).map_err(|error| ThreadStoreError::Internal {
            message: format!("invalid owner thread id in {}: {error}", record.id),
        })
    }

    async fn fork_history_segments(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<Vec<crate::fork_preparation::ForkHistorySegment>> {
        self.fork_history_segments_with_visibility(thread_id, false)
            .await
    }

    async fn fork_history_segments_with_visibility(
        &self,
        thread_id: ThreadId,
        include_archived: bool,
    ) -> ThreadStoreResult<Vec<crate::fork_preparation::ForkHistorySegment>> {
        let mut segments = Vec::new();
        let mut visited = std::collections::HashSet::new();
        let mut owner = thread_id;
        let mut rollout_id = self.current_rollout_id(thread_id).await?;
        let mut cutoff = None;
        loop {
            if !visited.insert(rollout_id) {
                return Err(ThreadStoreError::InvalidRequest {
                    message: format!("paginated history lineage contains a cycle at {rollout_id}"),
                });
            }
            let record = self.thread_record(owner).await?;
            if !include_archived
                && segments.is_empty()
                && record.metadata.contains_key("archived_at")
            {
                return Err(ThreadStoreError::ThreadNotFound { thread_id: owner });
            }
            let history = self.history_for_rollout(owner, rollout_id).await?;
            let Some(RolloutItem::SessionMeta(session_meta)) = history.first() else {
                return Err(ThreadStoreError::Internal {
                    message: format!("rollout {rollout_id} has no session header"),
                });
            };
            if session_meta.meta.history_mode != ThreadHistoryMode::Paginated
                || session_meta.meta.parent_thread_id.is_some()
                || session_meta.meta.subagent_history_start_ordinal.is_some()
            {
                return Err(ThreadStoreError::Unsupported {
                    operation: "prepare_fork",
                });
            }
            let positions = crate::original_history::history_positions(rollout_id, &history)?;
            let cutoff_index = match cutoff {
                Some(position) => crate::original_history::position_index(position, &positions)?,
                None => history.len(),
            };
            let next_base = session_meta.meta.history_base;
            segments.push(crate::fork_preparation::ForkHistorySegment {
                rollout_id,
                items: history[..cutoff_index].to_vec(),
            });
            if let Some(base) = next_base {
                cutoff = Some(base);
                owner = self.thread_id_for_rollout(base.thread_id).await?;
                rollout_id = base.thread_id;
            } else {
                break;
            }
        }
        segments.reverse();
        Ok(segments)
    }

    async fn projection_history(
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
        let created = self.create_params(params.thread_id).await?;
        let items = if created.history_mode == ThreadHistoryMode::Paginated {
            let segments = self
                .fork_history_segments_with_visibility(params.thread_id, params.include_archived)
                .await?;
            crate::fork_preparation::flatten_segments(&segments)?.0
        } else {
            self.history(params.thread_id).await?
        };
        Ok(StoredThreadHistory {
            thread_id: params.thread_id,
            items,
            revision: Some(revision),
        })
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
        let archived_at = optional_timestamp_metadata(&record, "archived_at")?;
        if archived_at.is_some() && !params.include_archived {
            return Err(ThreadStoreError::ThreadNotFound {
                thread_id: params.thread_id,
            });
        }
        let created = self.create_params(params.thread_id).await?;
        let patch = metadata_patch_from_record(&record)?;
        let history = if params.include_history {
            Some(
                self.projection_history(LoadThreadHistoryParams {
                    thread_id: params.thread_id,
                    include_archived: params.include_archived,
                })
                .await?,
            )
        } else {
            None
        };
        let section = match string_metadata(&record, "thread_section_id").as_deref() {
            Some(section_id) => crate::thread_sections::read_thread_section(
                self.store.as_ref(),
                &self.scope,
                section_id,
            )
            .await
            .map_err(|error| ThreadStoreError::Internal {
                message: error.to_string(),
            })?,
            None => None,
        };
        let section_position = record
            .metadata
            .get("section_position")
            .and_then(Value::as_i64);
        let section_entered_at = optional_timestamp_metadata(&record, "section_entered_at")?;
        Ok(StoredThread {
            creator_user_id: created
                .creator_user_id
                .clone()
                .or_else(|| patch.creator_user_id.clone()),
            creator_account_id: created
                .creator_account_id
                .clone()
                .or_else(|| patch.creator_account_id.clone()),
            originator: patch
                .originator
                .clone()
                .or_else(|| (!created.originator.is_empty()).then(|| created.originator.clone())),
            thread_id: params.thread_id,
            extra_config: created.extra_config.clone(),
            rollout_path: patch.rollout_path.clone(),
            forked_from_id: created.forked_from_id,
            attached_to_thread_id: created.forked_from_id.filter(|_| created.attached_thread),
            parent_thread_id: created.parent_thread_id,
            preview: patch.preview.clone().unwrap_or_default(),
            name: patch.name.clone().flatten(),
            model_provider: patch
                .model_provider
                .clone()
                .unwrap_or_else(|| created.metadata.model_provider.clone()),
            model: patch.model.clone(),
            reasoning_effort: patch.reasoning_effort.clone().flatten(),
            created_at: patch
                .created_at
                .unwrap_or(timestamp_metadata(&record, "created_at")?),
            updated_at: patch
                .updated_at
                .unwrap_or(timestamp_metadata(&record, "updated_at")?),
            recency_at: patch
                .advance_recency_at
                .or(patch.updated_at)
                .unwrap_or(timestamp_metadata(&record, "updated_at")?),
            archived_at,
            section,
            section_position,
            section_entered_at,
            project_id: patch.project_id.clone().flatten(),
            daybreak_enabled: patch.daybreak_enabled,
            cwd: patch
                .cwd
                .clone()
                .or_else(|| created.metadata.cwd.clone())
                .unwrap_or_default(),
            cli_version: patch.cli_version.clone().unwrap_or_default(),
            source: patch
                .source
                .clone()
                .unwrap_or_else(|| created.source.clone()),
            history_mode: created.history_mode,
            thread_source: patch
                .thread_source
                .clone()
                .flatten()
                .or_else(|| created.thread_source.clone()),
            agent_nickname: patch
                .agent_nickname
                .clone()
                .flatten()
                .or_else(|| created.source.get_nickname()),
            agent_role: patch
                .agent_role
                .clone()
                .flatten()
                .or_else(|| created.source.get_agent_role()),
            agent_path: patch
                .agent_path
                .clone()
                .flatten()
                .or_else(|| created.source.get_agent_path().map(Into::into)),
            git_info: None,
            approval_mode: patch.approval_mode.unwrap_or(AskForApproval::Never),
            permission_profile: patch
                .permission_profile
                .clone()
                .unwrap_or_else(PermissionProfile::read_only),
            token_usage: patch.token_usage.clone(),
            first_user_message: patch.first_user_message.clone(),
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
        Ok(self.model_ids.clone())
    }

    fn create_thread(&self, params: CreateThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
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
            if let Some(history_base) = params.history_base {
                let Some(source_thread_id) = params.forked_from_id else {
                    return Err(ThreadStoreError::InvalidRequest {
                        message: "history_base requires a matching paginated fork source"
                            .to_owned(),
                    });
                };
                if params.history_mode != ThreadHistoryMode::Paginated {
                    return Err(ThreadStoreError::InvalidRequest {
                        message: "history_base requires a paginated fork".to_owned(),
                    });
                }
                let segments = self.fork_history_segments(source_thread_id).await?;
                let segment = segments
                    .iter()
                    .find(|segment| segment.rollout_id == history_base.thread_id)
                    .ok_or_else(|| ThreadStoreError::InvalidRequest {
                        message: "history_base is outside the fork source lineage".to_owned(),
                    })?;
                let positions =
                    crate::original_history::history_positions(segment.rollout_id, &segment.items)?;
                crate::original_history::position_index(history_base, &positions)?;
            }
            let timestamp = Utc::now();
            let session_ordinal = params
                .history_base
                .map_or(0, |base| base.end_ordinal_exclusive);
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
                    thread_item_record(
                        params.thread_id,
                        params.thread_id,
                        session_ordinal,
                        &meta_item,
                    )?,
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
            let _guard = self.operation_lock.lock().await;
            let mut thread_record = self.thread_record(params.thread_id).await?;
            if thread_record.metadata.contains_key("archived_at") && !params.include_archived {
                return Err(ThreadStoreError::ThreadNotFound {
                    thread_id: params.thread_id,
                });
            }
            let items = match params.history {
                Some(supplied)
                    if matches!(
                        supplied.first(),
                        Some(RolloutItem::SessionMeta(meta)) if meta.meta.id == params.thread_id
                    ) =>
                {
                    self.projection_history(LoadThreadHistoryParams {
                        thread_id: params.thread_id,
                        include_archived: params.include_archived,
                    })
                    .await?
                    .items
                }
                Some(supplied) => {
                    let rollout_id = self.current_rollout_id(params.thread_id).await?;
                    let current_items = self.thread_item_records(params.thread_id).await?;
                    let mut mutations = current_items
                        .into_iter()
                        .map(|mut record| {
                            record.metadata.insert(
                                "lifecycle_status".to_owned(),
                                Value::String("tombstoned".to_owned()),
                            );
                            mutation(&self.scope, "node", "TOMBSTONE", record)
                        })
                        .collect::<Vec<_>>();
                    for (ordinal, item) in supplied.iter().enumerate() {
                        mutations.push(mutation(
                            &self.scope,
                            "node",
                            "REPLACE",
                            thread_item_record(params.thread_id, rollout_id, ordinal as u64, item)?,
                        ));
                    }
                    touch_thread_record(&mut thread_record);
                    mutations.push(mutation(
                        &self.scope,
                        "node",
                        "REPLACE",
                        thread_record.clone(),
                    ));
                    self.apply(mutations).await?;
                    supplied.as_ref().clone()
                }
                None => {
                    self.projection_history(LoadThreadHistoryParams {
                        thread_id: params.thread_id,
                        include_archived: params.include_archived,
                    })
                    .await?
                    .items
                }
            };
            if let Some(rollout_path) = params.rollout_path {
                let mut patch = metadata_patch_from_record(&thread_record)?;
                patch.rollout_path = Some(rollout_path);
                thread_record.metadata.insert(
                    "metadata_patch".to_owned(),
                    serde_json::to_value(&patch).map_err(json_error)?,
                );
                touch_thread_record(&mut thread_record);
                self.apply(vec![mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    thread_record,
                )])
                .await?;
            }
            Ok(Arc::new(items))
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
            let rollout_id = self.current_rollout_id(params.thread_id).await?;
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
            let first_ordinal = created
                .history_base
                .map_or(0, |base| base.end_ordinal_exclusive)
                .checked_add(history.len() as u64)
                .ok_or_else(|| ThreadStoreError::Internal {
                    message: "thread history ordinal overflow".to_owned(),
                })?;
            let mut mutations = persisted
                .iter()
                .enumerate()
                .map(|(index, item)| {
                    thread_item_record(
                        params.thread_id,
                        rollout_id,
                        first_ordinal + index as u64,
                        item,
                    )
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
        Box::pin(async move { self.projection_history(params).await })
    }

    fn read_thread(&self, params: ReadThreadParams) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(async move { self.stored_thread(params).await })
    }

    fn load_latest_model_context(
        &self,
        params: LoadThreadHistoryParams,
    ) -> ThreadStoreFuture<'_, StoredModelContext> {
        Box::pin(async move {
            let history = self.projection_history(params).await?;
            let created = self.create_params(history.thread_id).await?;
            let items = if created.history_mode == ThreadHistoryMode::Paginated {
                crate::fork_preparation::model_context(&history.items, history.items.len())?
            } else {
                history.items
            };
            Ok(StoredModelContext {
                thread_id: history.thread_id,
                items,
                revision: history.revision,
            })
        })
    }

    fn is_model_context_current(
        &self,
        params: LoadThreadHistoryParams,
        revision: String,
    ) -> ThreadStoreFuture<'_, bool> {
        Box::pin(async move {
            let record = self.thread_record(params.thread_id).await?;
            Ok(integer_metadata(&record, "revision").to_string() == revision)
        })
    }

    fn read_original_history(
        &self,
        thread_id: ThreadId,
        request: OriginalHistoryRequest,
    ) -> ThreadStoreFuture<'_, OriginalHistoryRead> {
        Box::pin(async move {
            let history = self
                .stored_history(LoadThreadHistoryParams {
                    thread_id,
                    include_archived: false,
                })
                .await?;
            let created = self.create_params(thread_id).await?;
            if self.current_rollout_id(thread_id).await? != thread_id {
                return Err(ThreadStoreError::Unsupported {
                    operation: "original_history_after_revert",
                });
            }
            if !is_paginated_root(&created) {
                return Err(ThreadStoreError::Unsupported {
                    operation: "original_history_requires_paginated_root",
                });
            }
            crate::original_history::read(thread_id, &history.items, request)
        })
    }

    fn prepare_fork(&self, params: PrepareForkParams) -> ThreadStoreFuture<'_, PreparedFork> {
        Box::pin(async move {
            let segments = self.fork_history_segments(params.thread_id).await?;
            crate::fork_preparation::prepare(params.thread_id, &segments, params.boundary)
        })
    }

    fn revert_thread(&self, params: RevertThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            let _guard = self.operation_lock.lock().await;
            let mut replacement = self.create_params(params.thread_id).await?;
            if replacement.history_mode != ThreadHistoryMode::Paginated {
                return Err(ThreadStoreError::Unsupported {
                    operation: "revert_thread",
                });
            }
            let segments = self.fork_history_segments(params.thread_id).await?;
            let prepared = crate::fork_preparation::prepare(
                params.thread_id,
                &segments,
                ForkBoundary::BeforeTurn(params.before_turn_id),
            )?;
            replacement.history_base = prepared.history_base;
            replacement.last_inherited_turn_id = prepared.last_inherited_turn_id.clone();
            replacement.multi_agent_version = params
                .multi_agent_version
                .or(replacement.multi_agent_version);
            let timestamp = Utc::now();
            let session_ordinal = replacement
                .history_base
                .map_or(0, |base| base.end_ordinal_exclusive);
            let session_meta = session_meta_from_create(&replacement, timestamp);
            let rollout_id = ThreadId::new();
            let meta_item = RolloutItem::SessionMeta(Box::new(SessionMetaLine {
                meta: session_meta,
                git: None,
            }));
            let mut thread_record = self.thread_record(params.thread_id).await?;
            thread_record.document = Some(serde_json::to_string(&replacement).map_err(json_error)?);
            thread_record.metadata.insert(
                "rollout_id".to_owned(),
                Value::String(rollout_id.to_string()),
            );
            let revision = integer_metadata(&thread_record, "revision") + 1;
            thread_record
                .metadata
                .insert("revision".to_owned(), Value::Number(revision.into()));
            thread_record.metadata.insert(
                "updated_at".to_owned(),
                Value::String(timestamp.to_rfc3339()),
            );
            self.apply(vec![
                mutation(&self.scope, "node", "REPLACE", thread_record),
                mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    thread_item_record(params.thread_id, rollout_id, session_ordinal, &meta_item)?,
                ),
            ])
            .await
        })
    }

    fn read_thread_by_rollout_path(
        &self,
        params: ReadThreadByRolloutPathParams,
    ) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(async move {
            let records = read_records(self.store.as_ref(), &self.scope, NODES_TABLE, None)
                .await
                .map_err(internal_error)?;
            for record in records.into_iter().filter(|record| {
                !is_tombstoned(record)
                    && record.metadata.get("codex_kind").and_then(Value::as_str)
                        == Some(THREAD_KIND)
            }) {
                let patch = metadata_patch_from_record(&record)?;
                if patch.rollout_path.as_deref() == Some(params.rollout_path.as_path()) {
                    let thread_id_value =
                        string_metadata(&record, "thread_id").ok_or_else(|| {
                            ThreadStoreError::Internal {
                                message: format!("graph record {} has no thread_id", record.id),
                            }
                        })?;
                    let thread_id = ThreadId::from_string(&thread_id_value).map_err(|error| {
                        ThreadStoreError::Internal {
                            message: format!("invalid thread id in {}: {error}", record.id),
                        }
                    })?;
                    return self
                        .stored_thread(ReadThreadParams {
                            thread_id,
                            include_archived: params.include_archived,
                            include_history: params.include_history,
                        })
                        .await;
                }
            }
            Err(ThreadStoreError::InvalidRequest {
                message: format!(
                    "no rollout found for path {}",
                    params.rollout_path.display()
                ),
            })
        })
    }

    fn list_threads(&self, _params: ListThreadsParams) -> ThreadStoreFuture<'_, ThreadPage> {
        Box::pin(async move {
            if _params.use_state_db_only {
                return Err(ThreadStoreError::Unsupported {
                    operation: "state_db_only_threads",
                });
            }
            let records = read_records(self.store.as_ref(), &self.scope, NODES_TABLE, None)
                .await
                .map_err(internal_error)?;
            let mut threads = Vec::new();
            for record in records.into_iter().filter(|record| {
                !is_tombstoned(record)
                    && record.metadata.get("codex_kind").and_then(Value::as_str)
                        == Some(THREAD_KIND)
            }) {
                let thread_id_value = string_metadata(&record, "thread_id").ok_or_else(|| {
                    ThreadStoreError::Internal {
                        message: format!("graph record {} has no thread_id", record.id),
                    }
                })?;
                let thread_id = ThreadId::from_string(&thread_id_value).map_err(|error| {
                    ThreadStoreError::Internal {
                        message: format!("invalid thread id in {}: {error}", record.id),
                    }
                })?;
                threads.push(
                    self.stored_thread(ReadThreadParams {
                        thread_id,
                        include_archived: true,
                        include_history: false,
                    })
                    .await?,
                );
            }
            threads.retain(|thread| {
                if let Some(ids) = &_params.included_thread_ids {
                    return ids.contains(&thread.thread_id);
                }
                true
            });
            threads.retain(|thread| {
                if !_params.allowed_sources.is_empty() {
                    return _params.allowed_sources.contains(&thread.source);
                }
                true
            });
            threads.retain(|thread| {
                if let Some(providers) = &_params.model_providers {
                    return providers.contains(&thread.model_provider);
                }
                true
            });
            threads.retain(|thread| {
                if let Some(filters) = &_params.cwd_filters {
                    return codex_rollout::matches_cwd_filters(&thread.cwd, filters);
                }
                true
            });
            threads.retain(|thread| {
                if let Some(section) = &_params.section {
                    return thread.section.as_ref().map(|section| &section.id) == section.as_ref();
                }
                true
            });
            threads.retain(|thread| {
                if let Some(project_id) = &_params.project_id {
                    return &thread.project_id == project_id;
                }
                true
            });
            threads.retain(|thread| thread.archived_at.is_some() == _params.archived);
            threads.retain(|thread| {
                if let Some(search_term) = &_params.search_term {
                    let search_term = search_term.to_lowercase();
                    return format!(
                        "{} {}",
                        thread.name.as_deref().unwrap_or_default(),
                        thread.preview
                    )
                    .to_lowercase()
                    .contains(&search_term);
                }
                true
            });
            match _params.relation_filter {
                Some(codex_thread_store::ThreadRelationFilter::DirectChildrenOf(parent)) => {
                    threads.retain(|thread| thread.parent_thread_id == Some(parent));
                }
                Some(codex_thread_store::ThreadRelationFilter::AttachedThreadsOf(parent)) => {
                    threads.retain(|thread| thread.attached_to_thread_id == Some(parent));
                }
                Some(codex_thread_store::ThreadRelationFilter::DescendantsOf(ancestor)) => {
                    let mut subtree = std::collections::BTreeSet::from([ancestor.to_string()]);
                    loop {
                        let mut discovered = false;
                        for thread in &threads {
                            if thread
                                .parent_thread_id
                                .is_some_and(|parent| subtree.contains(&parent.to_string()))
                            {
                                discovered |= subtree.insert(thread.thread_id.to_string());
                            }
                        }
                        if !discovered {
                            break;
                        }
                    }
                    threads.retain(|thread| {
                        thread.thread_id != ancestor
                            && subtree.contains(&thread.thread_id.to_string())
                    });
                }
                Some(codex_thread_store::ThreadRelationFilter::IncludeAttached) => {}
                None => threads.retain(|thread| thread.attached_to_thread_id.is_none()),
            }
            threads.sort_by(|left, right| {
                let ordering = match _params.sort_key {
                    codex_thread_store::ThreadSortKey::CreatedAt => {
                        left.created_at.cmp(&right.created_at)
                    }
                    codex_thread_store::ThreadSortKey::UpdatedAt => {
                        left.updated_at.cmp(&right.updated_at)
                    }
                    codex_thread_store::ThreadSortKey::RecencyAt => {
                        left.recency_at.cmp(&right.recency_at)
                    }
                    codex_thread_store::ThreadSortKey::SectionPosition => left
                        .section_position
                        .unwrap_or(i64::MAX)
                        .cmp(&right.section_position.unwrap_or(i64::MAX)),
                };
                ordering.then_with(|| left.thread_id.to_string().cmp(&right.thread_id.to_string()))
            });
            if _params.sort_direction == codex_thread_store::SortDirection::Desc {
                threads.reverse();
            }
            if let Some(cursor) = &_params.cursor {
                let position = threads
                    .iter()
                    .position(|thread| thread.thread_id.to_string() == *cursor)
                    .ok_or_else(|| ThreadStoreError::InvalidRequest {
                        message: format!("unknown thread-list cursor {cursor}"),
                    })?;
                threads = threads.into_iter().skip(position + 1).collect();
            }
            let next_cursor = if threads.len() > _params.page_size && _params.page_size > 0 {
                threads
                    .get(_params.page_size - 1)
                    .map(|thread| thread.thread_id.to_string())
            } else {
                None
            };
            threads.truncate(_params.page_size);
            Ok(ThreadPage {
                items: threads,
                next_cursor,
            })
        })
    }

    fn list_turns(&self, params: ListTurnsParams) -> ThreadStoreFuture<'_, TurnPage> {
        Box::pin(async move {
            let history = self
                .projection_history(LoadThreadHistoryParams {
                    thread_id: params.thread_id,
                    include_archived: params.include_archived,
                })
                .await?;
            Ok(crate::history_projection::list_turns(
                &history.items,
                params,
                history.revision.unwrap_or_default(),
            ))
        })
    }

    fn list_items(&self, params: ListItemsParams) -> ThreadStoreFuture<'_, ItemPage> {
        Box::pin(async move {
            let history = self
                .projection_history(LoadThreadHistoryParams {
                    thread_id: params.thread_id,
                    include_archived: params.include_archived,
                })
                .await?;
            Ok(crate::history_projection::list_items(
                &history.items,
                params,
            ))
        })
    }

    fn read_history_head(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ThreadHistoryHead> {
        Box::pin(async move {
            let history = self
                .projection_history(LoadThreadHistoryParams {
                    thread_id,
                    include_archived: true,
                })
                .await?;
            let mut head = crate::history_projection::history_head(&history.items);
            head.items_revision = history.revision;
            Ok(head)
        })
    }

    fn update_thread_metadata(
        &self,
        params: UpdateThreadMetadataParams,
    ) -> ThreadStoreFuture<'_, Option<StoredThread>> {
        Box::pin(async move {
            if params.patch.git_info.is_some() {
                return Err(ThreadStoreError::Unsupported {
                    operation: "git_metadata",
                });
            }
            if params.patch.is_empty() {
                return Ok(None);
            }
            let _guard = self.operation_lock.lock().await;
            let mut record = self.thread_record(params.thread_id).await?;
            if record.metadata.contains_key("archived_at") && !params.include_archived {
                return Err(ThreadStoreError::ThreadNotFound {
                    thread_id: params.thread_id,
                });
            }
            let mut patch = metadata_patch_from_record(&record)?;
            patch.merge(params.patch);
            record.metadata.insert(
                "metadata_patch".to_owned(),
                serde_json::to_value(&patch).map_err(json_error)?,
            );
            touch_thread_record(&mut record);
            self.apply(vec![mutation(&self.scope, "node", "REPLACE", record)])
                .await?;
            self.stored_thread(ReadThreadParams {
                thread_id: params.thread_id,
                include_archived: true,
                include_history: false,
            })
            .await
            .map(Some)
        })
    }

    fn archive_thread(&self, params: ArchiveThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            let _guard = self.operation_lock.lock().await;
            let mut record = self.thread_record(params.thread_id).await?;
            if record.metadata.contains_key("archived_at") {
                return Ok(());
            }
            record.metadata.insert(
                "archived_at".to_owned(),
                Value::String(Utc::now().to_rfc3339()),
            );
            touch_thread_record(&mut record);
            self.apply(vec![mutation(&self.scope, "node", "REPLACE", record)])
                .await
        })
    }

    fn unarchive_thread(&self, params: ArchiveThreadParams) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(async move {
            let _guard = self.operation_lock.lock().await;
            let mut record = self.thread_record(params.thread_id).await?;
            if record.metadata.remove("archived_at").is_some() {
                touch_thread_record(&mut record);
                self.apply(vec![mutation(&self.scope, "node", "REPLACE", record)])
                    .await?;
            }
            self.stored_thread(ReadThreadParams {
                thread_id: params.thread_id,
                include_archived: true,
                include_history: false,
            })
            .await
        })
    }

    fn delete_thread(&self, params: DeleteThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            let _guard = self.operation_lock.lock().await;
            let thread_record = self.thread_record(params.thread_id).await?;
            let thread_node_id = thread_record.id.clone();
            let item_records = self.thread_item_records(params.thread_id).await?;
            let model_id_records =
                read_records(self.store.as_ref(), &self.scope, NODES_TABLE, None)
                    .await
                    .map_err(internal_error)?
                    .into_iter()
                    .filter(|record| {
                        !is_tombstoned(record)
                            && record.metadata.get("codex_kind").and_then(Value::as_str)
                                == Some("codex.session_model_id")
                            && record.metadata.get("session_id").and_then(Value::as_str)
                                == Some(params.thread_id.to_string().as_str())
                    });
            let lineage_edges = read_records(self.store.as_ref(), &self.scope, EDGES_TABLE, None)
                .await
                .map_err(internal_error)?
                .into_iter()
                .filter(|record| {
                    string_metadata(record, "source_node_id").as_deref()
                        == Some(thread_node_id.as_str())
                        || string_metadata(record, "target_node_id").as_deref()
                            == Some(thread_node_id.as_str())
                });
            let mut mutations = Vec::new();
            for mut record in std::iter::once(thread_record)
                .chain(item_records)
                .chain(model_id_records)
            {
                record.metadata.insert(
                    "lifecycle_status".to_owned(),
                    Value::String("tombstoned".to_owned()),
                );
                mutations.push(mutation(&self.scope, "node", "TOMBSTONE", record));
            }
            for mut record in lineage_edges {
                record.metadata.insert(
                    "lifecycle_status".to_owned(),
                    Value::String("tombstoned".to_owned()),
                );
                mutations.push(mutation(&self.scope, "edge", "TOMBSTONE", record));
            }
            self.apply(mutations).await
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

fn is_paginated_root(params: &CreateThreadParams) -> bool {
    params.history_mode == ThreadHistoryMode::Paginated
        && params.history_base.is_none()
        && params.forked_from_id.is_none()
        && params.parent_thread_id.is_none()
        && params.subagent_history_start_ordinal.is_none()
}

fn thread_item_record(
    thread_id: ThreadId,
    rollout_id: ThreadId,
    ordinal: u64,
    item: &RolloutItem,
) -> ThreadStoreResult<GraphRecord> {
    Ok(GraphRecord {
        id: format!("codex.thread_item:{rollout_id}:{ordinal:020}"),
        document: Some(serde_json::to_string(item).map_err(json_error)?),
        metadata: metadata([
            ("codex_kind".to_owned(), json!(THREAD_ITEM_KIND)),
            ("thread_id".to_owned(), json!(thread_id.to_string())),
            ("rollout_id".to_owned(), json!(rollout_id.to_string())),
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

pub(crate) fn thread_record_id(thread_id: ThreadId) -> String {
    format!("codex.thread:{thread_id}")
}

pub(crate) fn string_metadata(record: &GraphRecord, key: &str) -> Option<String> {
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

fn optional_timestamp_metadata(
    record: &GraphRecord,
    key: &str,
) -> ThreadStoreResult<Option<DateTime<Utc>>> {
    if !record.metadata.contains_key(key) {
        return Ok(None);
    }
    timestamp_metadata(record, key).map(Some)
}

fn metadata_patch_from_record(record: &GraphRecord) -> ThreadStoreResult<ThreadMetadataPatch> {
    record
        .metadata
        .get("metadata_patch")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| ThreadStoreError::Internal {
            message: format!(
                "graph record {} has invalid metadata patch: {error}",
                record.id
            ),
        })
        .map(Option::unwrap_or_default)
}

fn touch_thread_record(record: &mut GraphRecord) {
    let revision = integer_metadata(record, "revision") + 1;
    record
        .metadata
        .insert("revision".to_owned(), Value::Number(revision.into()));
    record.metadata.insert(
        "updated_at".to_owned(),
        Value::String(Utc::now().to_rfc3339()),
    );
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
