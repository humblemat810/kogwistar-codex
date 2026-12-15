use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use codex_protocol::SessionId;
use codex_utils_model_facing_id::{ModelFacingId, ModelIdKey, ModelIdMap};
use kogwistar_store::{GraphMutationStore, GraphRecord, GraphScope};
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::store::{NODES_TABLE, is_tombstoned, metadata, mutation, read_records, scope};

const MODEL_ID_KIND: &str = "codex.session_model_id";

pub type ModelIdStoreFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

pub struct KogwistarSessionModelIdStore<S> {
    store: Arc<S>,
    scope: GraphScope,
    operation_lock: Arc<Mutex<()>>,
}

impl<S> Clone for KogwistarSessionModelIdStore<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            scope: self.scope.clone(),
            operation_lock: Arc::clone(&self.operation_lock),
        }
    }
}

impl<S> KogwistarSessionModelIdStore<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            scope: scope(&workspace_id.into()),
            operation_lock: Arc::new(Mutex::new(())),
        }
    }
}

impl<S: GraphMutationStore> KogwistarSessionModelIdStore<S> {
    async fn maps(&self, session: SessionId) -> Result<Vec<ModelIdMap>> {
        let records = read_records(self.store.as_ref(), &self.scope, NODES_TABLE, None).await?;
        let mut maps = records
            .into_iter()
            .filter(|record| {
                !is_tombstoned(record)
                    && record.metadata.get("codex_kind").and_then(Value::as_str)
                        == Some(MODEL_ID_KIND)
                    && record.metadata.get("session_id").and_then(Value::as_str)
                        == Some(session.to_string().as_str())
            })
            .map(|record| {
                let document = record.document.as_deref().ok_or_else(|| {
                    anyhow!("session model-ID record {} has no document", record.id)
                })?;
                serde_json::from_str::<ModelIdMap>(document).map_err(|error| {
                    anyhow!("session model-ID record {} is invalid: {error}", record.id)
                })
            })
            .collect::<Result<Vec<_>>>()?;
        maps.sort_by(|left, right| left.initial.salt().cmp(right.initial.salt()));
        Ok(maps)
    }

    async fn write_map(&self, session: SessionId, map: ModelIdMap) -> Result<()> {
        let kind = map.initial.salt().to_owned();
        let record = GraphRecord {
            id: model_record_id(session, &kind),
            document: Some(serde_json::to_string(&map)?),
            metadata: metadata([
                ("codex_kind".to_owned(), json!(MODEL_ID_KIND)),
                ("session_id".to_owned(), json!(session.to_string())),
                ("kind".to_owned(), json!(kind)),
            ]),
            embedding: None,
        };
        self.store
            .apply_graph_mutation(mutation(&self.scope, "node", "REPLACE", record))
            .await?;
        Ok(())
    }
}

impl<S: GraphMutationStore> codex_state::SessionModelIdStore for KogwistarSessionModelIdStore<S> {
    fn lookup(
        &self,
        session: SessionId,
        key: ModelIdKey,
    ) -> ModelIdStoreFuture<'_, Option<ModelFacingId>> {
        Box::pin(async move { Ok(key.lookup(&self.maps(session).await?)?) })
    }

    fn get_or_assign(
        &self,
        session: SessionId,
        key: ModelIdKey,
    ) -> ModelIdStoreFuture<'_, ModelFacingId> {
        Box::pin(async move {
            let _guard = self.operation_lock.lock().await;
            let kind = key.kind;
            let mut maps = self.maps(session).await?;
            let id = key.get_or_assign(&mut maps, rand::random)?;
            let map = maps
                .into_iter()
                .find(|map| map.initial.salt() == kind)
                .ok_or_else(|| anyhow!("assigned model-ID namespace {kind} is missing"))?;
            self.write_map(session, map).await?;
            Ok(id)
        })
    }

    fn snapshot(&self, session: SessionId) -> ModelIdStoreFuture<'_, Vec<ModelIdMap>> {
        Box::pin(async move { self.maps(session).await })
    }

    fn initialize(&self, session: SessionId, maps: Vec<ModelIdMap>) -> ModelIdStoreFuture<'_, ()> {
        Box::pin(async move {
            let _guard = self.operation_lock.lock().await;
            let existing = read_records(self.store.as_ref(), &self.scope, NODES_TABLE, None)
                .await?
                .into_iter()
                .filter(|record| {
                    !is_tombstoned(record)
                        && record.metadata.get("codex_kind").and_then(Value::as_str)
                            == Some(MODEL_ID_KIND)
                        && record.metadata.get("session_id").and_then(Value::as_str)
                            == Some(session.to_string().as_str())
                });
            let mut mutations = existing
                .map(|mut record| {
                    record.metadata.insert(
                        "lifecycle_status".to_owned(),
                        Value::String("tombstoned".to_owned()),
                    );
                    mutation(&self.scope, "node", "TOMBSTONE", record)
                })
                .collect::<Vec<_>>();
            for map in maps {
                let kind = map.initial.salt().to_owned();
                let record = GraphRecord {
                    id: model_record_id(session, &kind),
                    document: Some(serde_json::to_string(&map)?),
                    metadata: metadata([
                        ("codex_kind".to_owned(), json!(MODEL_ID_KIND)),
                        ("session_id".to_owned(), json!(session.to_string())),
                        ("kind".to_owned(), json!(kind)),
                    ]),
                    embedding: None,
                };
                mutations.push(mutation(&self.scope, "node", "REPLACE", record));
            }
            self.store.apply_graph_mutations_atomic(mutations).await?;
            Ok(())
        })
    }
}

fn model_record_id(session: SessionId, kind: &str) -> String {
    format!("codex.session_model_id:{session}:{kind}")
}
