use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use codex_protocol::ThreadId;
use kogwistar_store::{
    DistanceMetric, GraphMutationStore, GraphProjectionVectorQuery, GraphRecord, GraphScope,
    MetadataFilter, VectorQuery, similarity_from_distance,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;
use thiserror::Error;

use crate::store::{EDGES_TABLE, NODES_TABLE, is_tombstoned, mutation, read_records, scope};

const THREAD_ITEM_KIND: &str = "codex.thread_item";

#[derive(Debug, Error)]
pub enum HistoryMemoryError {
    #[error("history embedding failed: {0}")]
    Embedding(String),
    #[error("history graph operation failed: {0}")]
    Store(String),
    #[error("history embedding dimension changed from {expected} to {actual}")]
    DimensionChanged { expected: usize, actual: usize },
}

#[async_trait]
pub trait HistoryEmbedder: Send + Sync {
    async fn embed(&self, text: &str) -> Result<Vec<f32>, HistoryMemoryError>;
}

#[derive(Clone, Debug)]
pub struct LexicalEmbedder {
    dimension: usize,
}

impl Default for LexicalEmbedder {
    fn default() -> Self {
        Self::new(64)
    }
}

impl LexicalEmbedder {
    pub fn new(dimension: usize) -> Self {
        Self {
            dimension: dimension.max(1),
        }
    }
}

#[async_trait]
impl HistoryEmbedder for LexicalEmbedder {
    async fn embed(&self, text: &str) -> Result<Vec<f32>, HistoryMemoryError> {
        let mut vector = vec![0.0_f32; self.dimension];
        for token in text
            .split(|character: char| !character.is_alphanumeric())
            .filter(|token| !token.is_empty())
        {
            let mut hash = 2_166_136_261_u32;
            for byte in token.to_lowercase().bytes() {
                hash = (hash ^ u32::from(byte)).wrapping_mul(16_777_619);
            }
            let index = hash as usize % self.dimension;
            vector[index] += if hash & 1 == 0 { 1.0 } else { -1.0 };
        }
        let norm = vector.iter().map(|value| value * value).sum::<f32>().sqrt();
        if norm > 0.0 {
            for value in &mut vector {
                *value /= norm;
            }
        } else {
            vector[0] = 1.0;
        }
        Ok(vector)
    }
}

pub struct OpenAiCompatibleEmbedder {
    client: reqwest::Client,
    endpoint: String,
    api_key: String,
    model: String,
}

impl OpenAiCompatibleEmbedder {
    pub fn new(base_url: &str, api_key: &str, model: &str) -> Result<Self, HistoryMemoryError> {
        Self::with_timeout(base_url, api_key, model, Duration::from_secs(15))
    }

    pub fn with_timeout(
        base_url: &str,
        api_key: &str,
        model: &str,
        timeout: Duration,
    ) -> Result<Self, HistoryMemoryError> {
        if base_url.trim().is_empty() || api_key.is_empty() || model.trim().is_empty() {
            return Err(HistoryMemoryError::Embedding(
                "embedding base URL, API key, and model must not be empty".to_owned(),
            ));
        }
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .map_err(|error| HistoryMemoryError::Embedding(error.to_string()))?;
        Ok(Self {
            client,
            endpoint: format!("{}/embeddings", base_url.trim_end_matches('/')),
            api_key: api_key.to_owned(),
            model: model.to_owned(),
        })
    }

    pub fn from_env() -> Result<Self, HistoryMemoryError> {
        let base_url = required_env("KOGWISTAR_CODEX_EMBEDDING_BASE_URL")?;
        let api_key = required_env("KOGWISTAR_CODEX_EMBEDDING_API_KEY")?;
        let model = required_env("KOGWISTAR_CODEX_EMBEDDING_MODEL")?;
        Self::new(&base_url, &api_key, &model)
    }
}

#[async_trait]
impl HistoryEmbedder for OpenAiCompatibleEmbedder {
    async fn embed(&self, text: &str) -> Result<Vec<f32>, HistoryMemoryError> {
        let response = self
            .client
            .post(&self.endpoint)
            .bearer_auth(&self.api_key)
            .json(&serde_json::json!({ "model": self.model, "input": text }))
            .send()
            .await
            .map_err(|error| HistoryMemoryError::Embedding(error.to_string()))?;
        let status = response.status();
        let payload = response
            .json::<Value>()
            .await
            .map_err(|error| HistoryMemoryError::Embedding(error.to_string()))?;
        if !status.is_success() {
            return Err(HistoryMemoryError::Embedding(format!(
                "embedding endpoint returned {status}"
            )));
        }
        let coordinates = payload["data"][0]["embedding"]
            .as_array()
            .ok_or_else(|| {
                HistoryMemoryError::Embedding(
                    "embedding response has no data[0].embedding array".to_owned(),
                )
            })?
            .iter()
            .map(|value| {
                value.as_f64().map(|value| value as f32).ok_or_else(|| {
                    HistoryMemoryError::Embedding(
                        "embedding response contains a non-numeric coordinate".to_owned(),
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        if coordinates.is_empty() {
            return Err(HistoryMemoryError::Embedding(
                "embedding response contains no coordinates".to_owned(),
            ));
        }
        Ok(coordinates)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistoryEvidence {
    pub node_id: String,
    pub thread_id: String,
    pub ordinal: i64,
    pub score: f64,
    pub document: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistoryEdge {
    pub edge_id: String,
    pub kind: String,
    pub source_node_id: Option<String>,
    pub target_node_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistorySearchResult {
    pub query: String,
    pub evidence: Vec<HistoryEvidence>,
    pub edges: Vec<HistoryEdge>,
}

pub struct KogwistarHistoryMemory<S, E> {
    store: Arc<S>,
    scope: GraphScope,
    embedder: Arc<E>,
}

impl<S, E> KogwistarHistoryMemory<S, E> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>, embedder: Arc<E>) -> Self {
        Self {
            store,
            scope: scope(&workspace_id.into()),
            embedder,
        }
    }
}

impl<S: GraphMutationStore, E: HistoryEmbedder> KogwistarHistoryMemory<S, E> {
    pub async fn index_thread(&self, thread_id: ThreadId) -> Result<usize, HistoryMemoryError> {
        let records = read_records(self.store.as_ref(), &self.scope, NODES_TABLE, None)
            .await
            .map_err(store_error)?;
        let items = records
            .into_iter()
            .filter(|record| {
                !is_tombstoned(record)
                    && string_metadata(record, "codex_kind").as_deref() == Some(THREAD_ITEM_KIND)
                    && record
                        .document
                        .as_deref()
                        .is_some_and(|document| !is_session_meta(document))
                    && string_metadata(record, "thread_id").as_deref()
                        == Some(thread_id.to_string().as_str())
            })
            .collect::<Vec<_>>();
        let mut embedded = Vec::with_capacity(items.len());
        let mut expected_dimension = None;
        for mut record in items {
            let document = record.document.clone().ok_or_else(|| {
                HistoryMemoryError::Embedding(format!(
                    "thread item {} has no document to embed",
                    record.id
                ))
            })?;
            let embedding = self.embedder.embed(&document).await?;
            if let Some(expected) = expected_dimension {
                if embedding.len() != expected {
                    return Err(HistoryMemoryError::DimensionChanged {
                        expected,
                        actual: embedding.len(),
                    });
                }
            } else {
                expected_dimension = Some(embedding.len());
            }
            record.embedding = Some(embedding);
            embedded.push(record);
        }
        let count = embedded.len();
        if count == 0 {
            return Ok(0);
        }
        let mutations = embedded
            .into_iter()
            .map(|record| mutation(&self.scope, "node", "REPLACE", record))
            .collect();
        self.store
            .apply_graph_mutations_atomic(mutations)
            .await
            .map_err(store_error)?;
        Ok(count)
    }

    pub async fn search(
        &self,
        query: &str,
        thread_id: Option<ThreadId>,
        limit: usize,
        minimum_score: Option<f64>,
    ) -> Result<HistorySearchResult, HistoryMemoryError> {
        let embedding = self.embedder.embed(query).await?;
        let mut equals = BTreeMap::from([(
            "codex_kind".to_owned(),
            Value::String(THREAD_ITEM_KIND.to_owned()),
        )]);
        if let Some(thread_id) = thread_id {
            equals.insert("thread_id".to_owned(), Value::String(thread_id.to_string()));
        }
        let hits = self
            .store
            .graph_projection_vector_query(GraphProjectionVectorQuery {
                scope: self.scope.clone(),
                table: NODES_TABLE.to_owned(),
                query: VectorQuery {
                    embedding: embedding.clone(),
                    limit,
                    metadata: MetadataFilter { equals },
                    metric: DistanceMetric::Cosine,
                },
                embedding_dim: embedding.len(),
            })
            .await
            .map_err(store_error)?;
        let threshold = minimum_score.unwrap_or(0.05);
        let evidence = hits
            .into_iter()
            .filter_map(|hit| {
                if is_tombstoned(&hit.record) {
                    return None;
                }
                let score = similarity_from_distance(Some(hit.distance), DistanceMetric::Cosine)?;
                if score < threshold {
                    return None;
                }
                Some(HistoryEvidence {
                    node_id: hit.record.id.clone(),
                    thread_id: string_metadata(&hit.record, "thread_id")?,
                    ordinal: hit.record.metadata.get("ordinal").and_then(Value::as_i64)?,
                    score,
                    document: hit.record.document.clone()?,
                })
            })
            .collect::<Vec<_>>();
        let thread_node_ids = evidence
            .iter()
            .map(|item| format!("codex.thread:{}", item.thread_id))
            .collect::<BTreeSet<_>>();
        let edges = if thread_node_ids.is_empty() {
            Vec::new()
        } else {
            read_records(self.store.as_ref(), &self.scope, EDGES_TABLE, None)
                .await
                .map_err(store_error)?
                .into_iter()
                .filter(|record| !is_tombstoned(record))
                .filter(|record| {
                    string_metadata(record, "source_node_id")
                        .is_some_and(|id| thread_node_ids.contains(&id))
                        || string_metadata(record, "target_node_id")
                            .is_some_and(|id| thread_node_ids.contains(&id))
                })
                .map(|record| HistoryEdge {
                    edge_id: record.id.clone(),
                    kind: string_metadata(&record, "codex_kind").unwrap_or_default(),
                    source_node_id: string_metadata(&record, "source_node_id"),
                    target_node_id: string_metadata(&record, "target_node_id"),
                })
                .collect()
        };
        Ok(HistorySearchResult {
            query: query.to_owned(),
            evidence,
            edges,
        })
    }
}

fn required_env(name: &str) -> Result<String, HistoryMemoryError> {
    std::env::var(name).map_err(|_| {
        HistoryMemoryError::Embedding(format!("required environment variable {name} is not set"))
    })
}

fn is_session_meta(document: &str) -> bool {
    serde_json::from_str::<Value>(document)
        .ok()
        .and_then(|value| value.get("type").and_then(Value::as_str).map(str::to_owned))
        .as_deref()
        == Some("session_meta")
}

fn string_metadata(record: &GraphRecord, key: &str) -> Option<String> {
    record
        .metadata
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn store_error(error: kogwistar_store::StoreError) -> HistoryMemoryError {
    HistoryMemoryError::Store(error.to_string())
}
