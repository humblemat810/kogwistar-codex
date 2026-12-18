use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use codex_protocol::ThreadId;
use kogwistar_store::GraphMutationStore;
use serde_json::{Value, json};
use thiserror::Error;

use crate::history_memory::{HistoryEmbedder, HistoryMemoryError, KogwistarHistoryMemory};
use crate::llm_wiki_client::{LlmWikiMemoryClient, LlmWikiMemoryError};

#[derive(Debug, Error)]
pub enum MemoryPipelineError {
    #[error(transparent)]
    History(#[from] HistoryMemoryError),
    #[error(transparent)]
    Wiki(#[from] LlmWikiMemoryError),
}

pub struct KogwistarMemoryPipeline<S, E> {
    memory: Arc<KogwistarHistoryMemory<S, E>>,
    wiki: LlmWikiMemoryClient,
    workspace_id: String,
}

impl<S: GraphMutationStore + 'static, E: HistoryEmbedder + 'static> KogwistarMemoryPipeline<S, E> {
    pub fn new(
        store: Arc<S>,
        workspace_id: impl Into<String>,
        embedder: Arc<E>,
        wiki: LlmWikiMemoryClient,
    ) -> Self {
        let workspace_id = workspace_id.into();
        Self {
            memory: Arc::new(KogwistarHistoryMemory::new(
                store,
                workspace_id.clone(),
                embedder,
            )),
            wiki,
            workspace_id,
        }
    }

    pub async fn extract_thread(&self, thread_id: ThreadId) -> Result<Value, MemoryPipelineError> {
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
