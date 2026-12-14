use kogwistar_store::{
    GraphMutation, GraphMutationStore, GraphProjectionPageRead, GraphProjectionRead, GraphRecord,
    GraphScope, MetadataFilter, StoreResult,
};
use serde_json::{Map, Value, json};
use uuid::Uuid;

pub(crate) const NODES_TABLE: &str = "gke_nodes";
pub(crate) const EDGES_TABLE: &str = "gke_edges";
const PAGE_SIZE: usize = 512;

pub(crate) fn scope(workspace_id: &str) -> GraphScope {
    GraphScope {
        namespace: "codex".to_owned(),
        workspace_id: Some(workspace_id.to_owned()),
        graph_space: Some("codex".to_owned()),
    }
}

pub(crate) fn metadata(entries: impl IntoIterator<Item = (String, Value)>) -> Map<String, Value> {
    entries.into_iter().collect()
}

pub(crate) fn mutation(
    scope: &GraphScope,
    entity_kind: &str,
    operation: &str,
    record: GraphRecord,
) -> GraphMutation {
    GraphMutation {
        scope: scope.clone(),
        table: if entity_kind == "edge" {
            EDGES_TABLE.to_owned()
        } else {
            NODES_TABLE.to_owned()
        },
        entity_kind: entity_kind.to_owned(),
        event_id: Uuid::new_v4().to_string(),
        op: operation.to_owned(),
        payload: json!({
            "id": record.id,
            "document": record.document,
            "metadata": record.metadata,
        }),
        embedding_dim: record.embedding.as_ref().map_or(0, Vec::len),
        record,
    }
}

pub(crate) async fn read_records<S: GraphMutationStore + ?Sized>(
    store: &S,
    scope: &GraphScope,
    table: &str,
    ids: Option<Vec<String>>,
) -> StoreResult<Vec<GraphRecord>> {
    let mut records = Vec::new();
    let mut after_id = None;
    loop {
        let page = store
            .graph_projection_page(GraphProjectionPageRead {
                read: GraphProjectionRead {
                    scope: scope.clone(),
                    table: table.to_owned(),
                    ids: ids.clone(),
                    metadata: MetadataFilter::default(),
                    limit: PAGE_SIZE,
                },
                after_id: after_id.clone(),
            })
            .await?;
        let page_len = page.len();
        after_id = page.last().map(|record| record.id.clone());
        records.extend(page);
        if page_len < PAGE_SIZE {
            return Ok(records);
        }
    }
}

pub(crate) fn is_tombstoned(record: &GraphRecord) -> bool {
    record
        .metadata
        .get("lifecycle_status")
        .and_then(Value::as_str)
        .is_some_and(|status| matches!(status, "tombstoned" | "deleted"))
}
