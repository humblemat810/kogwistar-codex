use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use codex_protocol::ThreadId;
use kogwistar_store::{
    EntityEvent, EventWriteStore, GraphMutationStore, NewEntityEvent, ProjectionWriteStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

use crate::history_memory::{HistoryEmbedder, HistoryMemoryError, KogwistarHistoryMemory};
use crate::llm_wiki_client::{LlmWikiMemoryClient, LlmWikiMemoryError};
use crate::store::{NODES_TABLE, is_tombstoned, mutation, read_records, scope};

const THREAD_ITEM_KIND: &str = "codex.thread_item";
const PIPELINE_NAMESPACE_PREFIX: &str = "codex.memory.pipeline";
const FENCE_ENTITY_ID: &str = "consolidation";

#[derive(Debug, Error)]
pub enum MemoryPipelineError {
    #[error(transparent)]
    History(#[from] HistoryMemoryError),
    #[error(transparent)]
    Wiki(#[from] LlmWikiMemoryError),
    #[error("memory access denied for operation {operation}")]
    AccessDenied { operation: String },
    #[error("consolidation fence is held by another owner")]
    FenceHeld,
    #[error("memory governance store failed: {0}")]
    Store(String),
}

/// Optional ACL gate for memory capture and consolidation operations.
#[async_trait]
pub trait MemoryAccessGate: Send + Sync {
    async fn allowed(&self, workspace_id: &str, operation: &str) -> bool;
}

pub struct KogwistarMemoryPipeline<S, E> {
    store: Arc<S>,
    memory: Arc<KogwistarHistoryMemory<S, E>>,
    wiki: LlmWikiMemoryClient,
    workspace_id: String,
    gate: Option<Arc<dyn MemoryAccessGate>>,
}

impl<
    S: GraphMutationStore + EventWriteStore + ProjectionWriteStore + 'static,
    E: HistoryEmbedder + 'static,
> KogwistarMemoryPipeline<S, E>
{
    pub fn new(
        store: Arc<S>,
        workspace_id: impl Into<String>,
        embedder: Arc<E>,
        wiki: LlmWikiMemoryClient,
    ) -> Self {
        let workspace_id = workspace_id.into();
        Self {
            store: Arc::clone(&store),
            memory: Arc::new(KogwistarHistoryMemory::new(
                store,
                workspace_id.clone(),
                embedder,
            )),
            wiki,
            workspace_id,
            gate: None,
        }
    }

    pub fn with_gate(mut self, gate: Arc<dyn MemoryAccessGate>) -> Self {
        self.gate = Some(gate);
        self
    }

    pub fn memory(&self) -> &KogwistarHistoryMemory<S, E> {
        &self.memory
    }

    pub async fn extract_thread(&self, thread_id: ThreadId) -> Result<Value, MemoryPipelineError> {
        self.ensure_allowed("capture").await?;
        self.memory.index_thread(thread_id).await?;
        let result = self.memory.search("", Some(thread_id), 1, None).await?;
        let evidence = result.evidence.first().ok_or_else(|| {
            MemoryPipelineError::History(HistoryMemoryError::Embedding(
                "thread has no indexable evidence".to_owned(),
            ))
        })?;
        let statement = bounded(&evidence.document, 512);
        let record = json!({
            "workspace_id": self.workspace_id,
            "session_id": evidence.thread_id,
            "kind": "finding",
            "statement": statement,
            "rationale": "Bounded extraction from canonical Codex rollout evidence",
            "confidence": "verified",
            "evidence": [{
                "kind": "source_span",
                "source_document_id": evidence.node_id,
                "excerpt": bounded(&evidence.document, 4_000),
            }],
            "source_watermark": evidence.ordinal,
            "metadata": {"ordinal": evidence.ordinal},
        });
        self.wiki.capture(record).await.map_err(Into::into)
    }

    pub async fn consolidate_workspace(&self) -> Result<Vec<Value>, MemoryPipelineError> {
        self.ensure_allowed("consolidate").await?;
        let review = self
            .wiki
            .review(&self.workspace_id, None, None, None, 100, &[])
            .await?;
        let Some(records) = review.get("records").and_then(Value::as_array) else {
            return Ok(Vec::new());
        };

        let mut groups: BTreeMap<String, Vec<&Value>> = BTreeMap::new();
        for record in records {
            let Some(statement) = record.get("statement").and_then(Value::as_str) else {
                continue;
            };
            let normalized = normalize_statement(statement);
            if !normalized.is_empty() {
                groups.entry(normalized).or_default().push(record);
            }
        }

        let mut captures = Vec::new();
        for records in groups.into_values().filter(|records| records.len() > 1) {
            let mut evidence = Vec::new();
            let mut evidence_keys = BTreeSet::new();
            for items in records
                .iter()
                .filter_map(|record| record.get("evidence").and_then(Value::as_array))
            {
                for item in items {
                    let key = (
                        item.get("kind")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned(),
                        item.get("source_document_id")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned(),
                    );
                    if evidence_keys.insert(key) && evidence.len() < 16 {
                        evidence.push(item.clone());
                    }
                }
            }
            if evidence_keys.len() < 2 {
                continue;
            }

            let latest = records
                .iter()
                .copied()
                .max_by_key(|record| {
                    record
                        .get("created_at_ms")
                        .and_then(Value::as_i64)
                        .unwrap_or(i64::MIN)
                })
                .expect("groups always contain at least two records");
            let mut record = latest.clone();
            let Some(object) = record.as_object_mut() else {
                continue;
            };
            object.remove("memory_id");
            object.insert("workspace_id".to_owned(), json!(self.workspace_id));
            object.insert("lifecycle_status".to_owned(), json!("reviewed"));
            if records.iter().any(|record| {
                record
                    .get("confidence")
                    .and_then(Value::as_str)
                    .is_some_and(|confidence| confidence.eq_ignore_ascii_case("verified"))
            }) {
                object.insert("confidence".to_owned(), json!("verified"));
            }
            let source_watermark = records
                .iter()
                .filter_map(|record| record.get("source_watermark").and_then(Value::as_u64))
                .max()
                .unwrap_or(0);
            object.insert("source_watermark".to_owned(), json!(source_watermark));
            object.insert("evidence".to_owned(), Value::Array(evidence));
            object.insert(
                "supersedes_memory_ids".to_owned(),
                json!(
                    records
                        .iter()
                        .filter_map(|record| record.get("memory_id").and_then(Value::as_str))
                        .collect::<Vec<_>>()
                ),
            );
            let mut metadata = latest
                .get("metadata")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            metadata.insert("consolidated_count".to_owned(), json!(records.len()));
            object.insert("metadata".to_owned(), Value::Object(metadata));
            captures.push(self.wiki.capture(record).await?);
        }
        Ok(captures)
    }
}

impl<
    S: GraphMutationStore + EventWriteStore + ProjectionWriteStore + 'static,
    E: HistoryEmbedder + 'static,
> KogwistarMemoryPipeline<S, E>
{
    fn pipeline_namespace(&self) -> String {
        format!("{PIPELINE_NAMESPACE_PREFIX}:{}", self.workspace_id)
    }

    async fn pipeline_events(&self) -> Result<Vec<EntityEvent>, MemoryPipelineError> {
        self.store
            .replay_events(&self.pipeline_namespace(), 0, usize::MAX)
            .await
            .map_err(|error| MemoryPipelineError::Store(error.to_string()))
    }

    async fn append_pipeline_event(
        &self,
        entity_kind: &str,
        entity_id: &str,
        op: &str,
        payload: Value,
    ) -> Result<(), MemoryPipelineError> {
        self.store
            .append_entity_event(
                &self.pipeline_namespace(),
                NewEntityEvent {
                    event_id: uuid::Uuid::new_v4().to_string(),
                    entity_kind: entity_kind.to_owned(),
                    entity_id: entity_id.to_owned(),
                    op: op.to_owned(),
                    payload,
                },
            )
            .await
            .map_err(|error| MemoryPipelineError::Store(error.to_string()))?;
        Ok(())
    }

    async fn ensure_allowed(&self, operation: &str) -> Result<(), MemoryPipelineError> {
        if let Some(gate) = &self.gate
            && !gate.allowed(&self.workspace_id, operation).await
        {
            return Err(MemoryPipelineError::AccessDenied {
                operation: operation.to_owned(),
            });
        }
        Ok(())
    }

    async fn active_lease(
        &self,
        entity_id: &str,
    ) -> Result<Option<LeaseWire>, MemoryPipelineError> {
        let latest = self
            .pipeline_events()
            .await?
            .into_iter()
            .rev()
            .find(|event| {
                event.entity_id == entity_id
                    && (event.op == "lease.acquire" || event.op == "lease.release")
            });
        let Some(event) = latest.filter(|event| event.op == "lease.acquire") else {
            return Ok(None);
        };
        let lease: LeaseWire = serde_json::from_value(event.payload)
            .map_err(|error| MemoryPipelineError::Store(error.to_string()))?;
        if lease.expires_at_ms > now_millis() {
            Ok(Some(lease))
        } else {
            Ok(None)
        }
    }

    async fn lease_slot(
        &self,
        entity_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<bool, MemoryPipelineError> {
        if let Some(lease) = self.active_lease(entity_id).await? {
            return Ok(lease.owner == owner);
        }
        self.append_pipeline_event(
            "memory.lease",
            entity_id,
            "lease.acquire",
            serde_json::to_value(LeaseWire {
                owner: owner.to_owned(),
                expires_at_ms: i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX) + now_millis(),
            })
            .map_err(|error| MemoryPipelineError::Store(error.to_string()))?,
        )
        .await?;
        Ok(true)
    }

    async fn release_lease_slot(
        &self,
        entity_id: &str,
        owner: &str,
    ) -> Result<(), MemoryPipelineError> {
        if let Some(lease) = self.active_lease(entity_id).await?
            && lease.owner == owner
        {
            self.append_pipeline_event(
                "memory.lease",
                entity_id,
                "lease.release",
                serde_json::to_value(LeaseWire {
                    owner: owner.to_owned(),
                    expires_at_ms: 0,
                })
                .map_err(|error| MemoryPipelineError::Store(error.to_string()))?,
            )
            .await?;
        }
        Ok(())
    }

    pub async fn acquire_extraction_lease(
        &self,
        thread_id: ThreadId,
        owner: &str,
        ttl: Duration,
    ) -> Result<bool, MemoryPipelineError> {
        self.lease_slot(&format!("thread:{thread_id}"), owner, ttl)
            .await
    }

    pub async fn release_extraction_lease(
        &self,
        thread_id: ThreadId,
        owner: &str,
    ) -> Result<(), MemoryPipelineError> {
        self.release_lease_slot(&format!("thread:{thread_id}"), owner)
            .await
    }

    pub async fn acquire_consolidation_fence(
        &self,
        owner: &str,
        ttl: Duration,
    ) -> Result<bool, MemoryPipelineError> {
        self.lease_slot(FENCE_ENTITY_ID, owner, ttl).await
    }

    pub async fn release_consolidation_fence(
        &self,
        owner: &str,
    ) -> Result<(), MemoryPipelineError> {
        self.release_lease_slot(FENCE_ENTITY_ID, owner).await
    }

    pub async fn extract_thread_idempotent(
        &self,
        thread_id: ThreadId,
        idempotency_key: &str,
    ) -> Result<Value, MemoryPipelineError> {
        let entity_id = format!("thread:{thread_id}");
        for event in self.pipeline_events().await? {
            if event.entity_id == entity_id && event.op == "capture.record" {
                let recorded: CaptureWire = serde_json::from_value(event.payload)
                    .map_err(|error| MemoryPipelineError::Store(error.to_string()))?;
                if recorded.idempotency_key == idempotency_key {
                    return Ok(recorded.result);
                }
            }
        }
        let result = self.extract_thread(thread_id).await?;
        self.append_pipeline_event(
            "memory.capture",
            &entity_id,
            "capture.record",
            serde_json::to_value(CaptureWire {
                idempotency_key: idempotency_key.to_owned(),
                result: result.clone(),
            })
            .map_err(|error| MemoryPipelineError::Store(error.to_string()))?,
        )
        .await?;
        Ok(result)
    }

    pub async fn consolidate_workspace_fenced(
        &self,
        owner: &str,
        ttl: Duration,
    ) -> Result<Vec<Value>, MemoryPipelineError> {
        if !self.acquire_consolidation_fence(owner, ttl).await? {
            return Err(MemoryPipelineError::FenceHeld);
        }
        let result = self.consolidate_workspace().await;
        self.release_consolidation_fence(owner).await?;
        result
    }

    pub async fn tombstone_thread_evidence(
        &self,
        thread_id: ThreadId,
    ) -> Result<usize, MemoryPipelineError> {
        let scope = scope(&self.workspace_id);
        let records = read_records(self.store.as_ref(), &scope, NODES_TABLE, None)
            .await
            .map_err(|error| MemoryPipelineError::Store(error.to_string()))?;
        let mut mutations = Vec::new();
        for mut record in records {
            let indexable = record.metadata.get("codex_kind").and_then(Value::as_str)
                == Some(THREAD_ITEM_KIND)
                && record.metadata.get("thread_id").and_then(Value::as_str)
                    == Some(thread_id.to_string().as_str())
                && !is_tombstoned(&record)
                && record
                    .document
                    .as_deref()
                    .is_some_and(|document| !is_session_meta(document));
            if !indexable {
                continue;
            }
            record
                .metadata
                .insert("lifecycle_status".to_owned(), json!("tombstoned"));
            mutations.push(mutation(&scope, "node", "REPLACE", record));
        }
        let count = mutations.len();
        if count > 0 {
            self.store
                .apply_graph_mutations_atomic(mutations)
                .await
                .map_err(|error| MemoryPipelineError::Store(error.to_string()))?;
        }
        Ok(count)
    }

    pub async fn retract_deleted_evidence_memories(
        &self,
    ) -> Result<Vec<Value>, MemoryPipelineError> {
        let scope = scope(&self.workspace_id);
        let tombstoned: BTreeSet<String> =
            read_records(self.store.as_ref(), &scope, NODES_TABLE, None)
                .await
                .map_err(|error| MemoryPipelineError::Store(error.to_string()))?
                .into_iter()
                .filter(is_tombstoned)
                .map(|record| record.id)
                .collect();
        if tombstoned.is_empty() {
            return Ok(Vec::new());
        }
        let review = self
            .wiki
            .review(&self.workspace_id, None, None, None, 100, &[])
            .await?;
        let Some(records) = review.get("records").and_then(Value::as_array) else {
            return Ok(Vec::new());
        };
        let mut captures = Vec::new();
        for record in records {
            let referenced = record
                .get("evidence")
                .and_then(Value::as_array)
                .is_some_and(|items| {
                    items.iter().any(|item| {
                        item.get("source_document_id")
                            .and_then(Value::as_str)
                            .is_some_and(|id| tombstoned.contains(id))
                    })
                });
            if !referenced {
                continue;
            }
            let mut record = record.clone();
            let Some(object) = record.as_object_mut() else {
                continue;
            };
            let superseded = object
                .get("memory_id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            object.remove("memory_id");
            object.insert("lifecycle_status".to_owned(), json!("tombstoned"));
            object.insert("evidence".to_owned(), json!([]));
            if let Some(memory_id) = superseded {
                object.insert("supersedes_memory_ids".to_owned(), json!([memory_id]));
            }
            captures.push(self.wiki.capture(record).await?);
        }
        Ok(captures)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LeaseWire {
    owner: String,
    expires_at_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CaptureWire {
    idempotency_key: String,
    result: Value,
}

fn now_millis() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn is_session_meta(document: &str) -> bool {
    serde_json::from_str::<Value>(document)
        .ok()
        .and_then(|value| value.get("type").and_then(Value::as_str).map(str::to_owned))
        .as_deref()
        == Some("session_meta")
}

fn normalize_statement(statement: &str) -> String {
    statement
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn bounded(text: &str, maximum: usize) -> String {
    text.chars().take(maximum).collect()
}
