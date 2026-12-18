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
}

fn bounded(text: &str, maximum: usize) -> String {
    text.chars().take(maximum).collect()
}
