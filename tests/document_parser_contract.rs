mod common;

use std::path::PathBuf;
use std::sync::Arc;

use kogwistar_codex::{
    DocumentParserError, HydratedTextPointer, KogwistarDocumentParser, SemanticNode,
};
use kogwistar_store::{
    GraphMutationStore, GraphProjectionRead, GraphRecord, GraphScope, MetadataFilter,
};
use kogwistar_store_memory::InMemoryStore;

const PARSER_REVISION: &str = "92b8f80088a435d104c561d032b8390376c3a095";

#[tokio::test]
async fn parser_ingest_persists_validated_graph_and_is_idempotent() {
    let backend = common::backend();
    let parser = parser(backend.clone());
    let raw_text = "# Alpha\n\nFirst paragraph.\n\n## Detail\n\nSecond paragraph.";

    let first = parser
        .ingest_markdown("document-a", "Design", raw_text)
        .await
        .unwrap();
    assert!(first.node_count >= 3);
    assert_eq!(first.edge_count, first.node_count - 1);
    assert_eq!(first.source_sha256.len(), 64);
    assert!(!first.root_node_id.is_empty());

    let nodes = document_records(&backend, "gke_nodes", "document-a").await;
    let edges = document_records(&backend, "gke_edges", "document-a").await;
    assert_eq!(nodes.len(), first.node_count);
    assert_eq!(edges.len(), first.edge_count);
    assert!(nodes.iter().all(|record| {
        record
            .metadata
            .get("parser_revision")
            .and_then(|value| value.as_str())
            == Some(PARSER_REVISION)
            && record
                .metadata
                .get("source_sha256")
                .and_then(|value| value.as_str())
                == Some(first.source_sha256.as_str())
    }));

    let second = parser
        .ingest_markdown("document-a", "Design", raw_text)
        .await
        .unwrap();
    assert_eq!(second.root_node_id, first.root_node_id);
    assert_eq!(second.node_count, first.node_count);
    assert_eq!(second.edge_count, first.edge_count);
    assert_eq!(
        document_records(&backend, "gke_nodes", "document-a")
            .await
            .len(),
        first.node_count
    );
    assert_eq!(
        document_records(&backend, "gke_edges", "document-a")
            .await
            .len(),
        first.edge_count
    );
}

#[tokio::test]
async fn parser_ingest_rejects_tampered_source_spans_without_writes() {
    let backend = common::backend();
    let parser = parser(backend.clone());
    let raw_text = "# Alpha\n\nFirst paragraph.";
    let mut parsed = parser
        .parse_markdown("document-b", "Design", raw_text)
        .await
        .expect("the real parser should produce a tree");
    let pointer = first_pointer_mut(&mut parsed.semantic_tree)
        .expect("the real parser should produce grounded evidence");
    pointer.verbatim_text = "tampered".to_owned();

    let error = parser
        .ingest_parsed_markdown("document-b", raw_text, parsed)
        .await
        .unwrap_err();
    assert!(matches!(error, DocumentParserError::Validation(_)));
    assert!(
        document_records(&backend, "gke_nodes", "document-b")
            .await
            .is_empty()
    );
    assert!(
        document_records(&backend, "gke_edges", "document-b")
            .await
            .is_empty()
    );
}

fn parser(store: Arc<InMemoryStore>) -> KogwistarDocumentParser<InMemoryStore> {
    let executable = format!(
        "kogwistar-codex-parser-worker{}",
        std::env::consts::EXE_SUFFIX
    );
    KogwistarDocumentParser::with_parser_binary(
        store,
        "workspace-a",
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target/parser-worker/debug")
            .join(executable),
    )
}

fn first_pointer_mut(node: &mut SemanticNode) -> Option<&mut HydratedTextPointer> {
    if let Some(pointer) = node.total_content_pointers.first_mut() {
        return Some(pointer);
    }
    for child in &mut node.child_nodes {
        if let Some(pointer) = first_pointer_mut(child) {
            return Some(pointer);
        }
    }
    None
}

async fn document_records(
    store: &InMemoryStore,
    table: &str,
    document_id: &str,
) -> Vec<GraphRecord> {
    store
        .graph_projection_records(GraphProjectionRead {
            scope: GraphScope {
                namespace: "codex".to_owned(),
                workspace_id: Some("workspace-a".to_owned()),
                graph_space: Some("codex".to_owned()),
            },
            table: table.to_owned(),
            ids: None,
            metadata: MetadataFilter::default(),
            limit: 512,
        })
        .await
        .unwrap()
        .into_iter()
        .filter(|record| {
            record
                .metadata
                .get("document_id")
                .and_then(|value| value.as_str())
                == Some(document_id)
        })
        .collect()
}
