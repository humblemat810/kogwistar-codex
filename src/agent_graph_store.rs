use std::collections::BTreeSet;
use std::sync::Arc;

use codex_agent_graph_store::{
    AgentGraphStore, AgentGraphStoreError, AgentGraphStoreFuture, ThreadSpawnEdgeStatus,
};
use codex_protocol::ThreadId;
use kogwistar_store::{GraphMutationStore, GraphRecord, GraphScope, StoreError};
use serde_json::{Value, json};

use crate::store::{EDGES_TABLE, metadata, mutation, read_records, scope};

const SPAWN_EDGE_KIND: &str = "codex.thread.spawned";
const THREAD_NODE_KIND: &str = "codex.thread";

pub struct KogwistarAgentGraphStore<S> {
    store: Arc<S>,
    scope: GraphScope,
}

impl<S> Clone for KogwistarAgentGraphStore<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            scope: self.scope.clone(),
        }
    }
}

impl<S> KogwistarAgentGraphStore<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            scope: scope(&workspace_id.into()),
        }
    }
}

impl<S: GraphMutationStore> KogwistarAgentGraphStore<S> {
    async fn spawn_edges(&self) -> Result<Vec<GraphRecord>, AgentGraphStoreError> {
        let records = read_records(self.store.as_ref(), &self.scope, EDGES_TABLE, None)
            .await
            .map_err(internal_error)?;
        Ok(records
            .into_iter()
            .filter(|record| {
                record.metadata.get("codex_kind").and_then(Value::as_str) == Some(SPAWN_EDGE_KIND)
            })
            .collect())
    }
}

impl<S: GraphMutationStore> AgentGraphStore for KogwistarAgentGraphStore<S> {
    fn upsert_thread_spawn_edge(
        &self,
        parent_thread_id: ThreadId,
        child_thread_id: ThreadId,
        status: ThreadSpawnEdgeStatus,
    ) -> AgentGraphStoreFuture<'_, ()> {
        Box::pin(async move {
            let mutations = vec![
                mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    thread_node(parent_thread_id),
                ),
                mutation(&self.scope, "node", "REPLACE", thread_node(child_thread_id)),
                mutation(
                    &self.scope,
                    "edge",
                    "REPLACE",
                    spawn_edge(parent_thread_id, child_thread_id, status),
                ),
            ];
            self.store
                .apply_graph_mutations_atomic(mutations)
                .await
                .map_err(internal_error)?;
            Ok(())
        })
    }

    fn set_thread_spawn_edge_status(
        &self,
        child_thread_id: ThreadId,
        status: ThreadSpawnEdgeStatus,
    ) -> AgentGraphStoreFuture<'_, ()> {
        Box::pin(async move {
            let edge_id = spawn_edge_id(child_thread_id);
            let Some(mut edge) = self
                .spawn_edges()
                .await?
                .into_iter()
                .find(|record| record.id == edge_id)
            else {
                return Ok(());
            };
            edge.metadata.insert(
                "status".to_owned(),
                Value::String(status_name(status).to_owned()),
            );
            self.store
                .apply_graph_mutation(mutation(&self.scope, "edge", "REPLACE", edge))
                .await
                .map_err(internal_error)?;
            Ok(())
        })
    }

    fn list_thread_spawn_children(
        &self,
        parent_thread_id: ThreadId,
        status_filter: Option<ThreadSpawnEdgeStatus>,
    ) -> AgentGraphStoreFuture<'_, Vec<ThreadId>> {
        Box::pin(async move {
            let mut children = self
                .spawn_edges()
                .await?
                .into_iter()
                .filter(|record| {
                    string_metadata(record, "parent_thread_id")
                        == Some(parent_thread_id.to_string())
                        && status_matches(record, status_filter)
                })
                .map(|record| required_thread_id(&record, "child_thread_id"))
                .collect::<Result<Vec<_>, _>>()?;
            children.sort_by_key(ToString::to_string);
            Ok(children)
        })
    }

    fn list_thread_spawn_descendants(
        &self,
        root_thread_id: ThreadId,
        status_filter: Option<ThreadSpawnEdgeStatus>,
    ) -> AgentGraphStoreFuture<'_, Vec<ThreadId>> {
        Box::pin(async move {
            let edges = self.spawn_edges().await?;
            let mut visited = BTreeSet::from([root_thread_id.to_string()]);
            let mut current_level = vec![root_thread_id.to_string()];
            let mut descendants = Vec::new();
            while !current_level.is_empty() {
                let mut next_level = Vec::new();
                for parent_id in &current_level {
                    for edge in edges.iter().filter(|record| {
                        string_metadata(record, "parent_thread_id").as_deref()
                            == Some(parent_id.as_str())
                            && status_matches(record, status_filter)
                    }) {
                        let child = required_thread_id(edge, "child_thread_id")?;
                        if visited.insert(child.to_string()) {
                            next_level.push(child);
                        }
                    }
                }
                next_level.sort_by_key(ToString::to_string);
                descendants.extend(next_level.iter().copied());
                current_level = next_level
                    .into_iter()
                    .map(|thread_id| thread_id.to_string())
                    .collect();
            }
            Ok(descendants)
        })
    }
}

fn thread_node(thread_id: ThreadId) -> GraphRecord {
    GraphRecord {
        id: format!("codex.thread:{thread_id}"),
        document: None,
        metadata: metadata([
            ("codex_kind".to_owned(), json!(THREAD_NODE_KIND)),
            ("thread_id".to_owned(), json!(thread_id.to_string())),
        ]),
        embedding: None,
    }
}

fn spawn_edge(
    parent_thread_id: ThreadId,
    child_thread_id: ThreadId,
    status: ThreadSpawnEdgeStatus,
) -> GraphRecord {
    GraphRecord {
        id: spawn_edge_id(child_thread_id),
        document: None,
        metadata: metadata([
            ("codex_kind".to_owned(), json!(SPAWN_EDGE_KIND)),
            (
                "parent_thread_id".to_owned(),
                json!(parent_thread_id.to_string()),
            ),
            (
                "child_thread_id".to_owned(),
                json!(child_thread_id.to_string()),
            ),
            (
                "source_node_id".to_owned(),
                json!(format!("codex.thread:{parent_thread_id}")),
            ),
            (
                "target_node_id".to_owned(),
                json!(format!("codex.thread:{child_thread_id}")),
            ),
            ("status".to_owned(), json!(status_name(status))),
        ]),
        embedding: None,
    }
}

fn spawn_edge_id(child_thread_id: ThreadId) -> String {
    format!("codex.thread_spawn:{child_thread_id}")
}

fn status_name(status: ThreadSpawnEdgeStatus) -> &'static str {
    match status {
        ThreadSpawnEdgeStatus::Open => "open",
        ThreadSpawnEdgeStatus::Closed => "closed",
    }
}

fn status_matches(record: &GraphRecord, filter: Option<ThreadSpawnEdgeStatus>) -> bool {
    filter.is_none_or(|status| {
        string_metadata(record, "status").as_deref() == Some(status_name(status))
    })
}

fn string_metadata(record: &GraphRecord, key: &str) -> Option<String> {
    record
        .metadata
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn required_thread_id(record: &GraphRecord, key: &str) -> Result<ThreadId, AgentGraphStoreError> {
    let value = string_metadata(record, key).ok_or_else(|| AgentGraphStoreError::Internal {
        message: format!("graph record {} is missing {key}", record.id),
    })?;
    ThreadId::from_string(&value).map_err(|error| AgentGraphStoreError::Internal {
        message: format!("graph record {} has invalid {key}: {error}", record.id),
    })
}

fn internal_error(error: StoreError) -> AgentGraphStoreError {
    AgentGraphStoreError::Internal {
        message: error.to_string(),
    }
}
