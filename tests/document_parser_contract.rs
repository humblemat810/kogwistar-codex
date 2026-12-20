mod common;

use std::path::PathBuf;
use std::sync::Arc;

use codex_attachment_store::{
    AttachmentStore, AttachmentStoreErrorKind, ResolveRequest, UploadContent, UploadRequest,
    UploadResult,
};
use kogwistar_codex::{
    DocumentParserError, HydratedTextPointer, KogwistarAttachmentStore, KogwistarDocumentParser,
    SemanticNode,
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

#[tokio::test]
async fn parser_ingest_fake_mode_stamps_parse_mode_and_is_idempotent() {
    let backend = common::backend();
    let parser = parser(backend.clone());
    let raw_text = "# Alpha\n\nBody paragraph for fake mode.";

    let first = parser
        .ingest_markdown_in_mode("document-fake", "Design", raw_text, "fake", None)
        .await
        .expect("fake mode must parse through the deterministic provider");
    assert!(first.node_count >= 2);
    assert_eq!(first.edge_count, first.node_count - 1);
    assert_eq!(
        first
            .diagnostics
            .get("assignment_mode")
            .and_then(|value| value.as_str()),
        Some("fake")
    );

    let nodes = document_records(&backend, "gke_nodes", "document-fake").await;
    let edges = document_records(&backend, "gke_edges", "document-fake").await;
    assert_eq!(nodes.len(), first.node_count);
    assert_eq!(edges.len(), first.edge_count);
    assert!(nodes.iter().chain(edges.iter()).all(|record| {
        record
            .metadata
            .get("parse_mode")
            .and_then(|value| value.as_str())
            == Some("fake")
    }));

    let second = parser
        .ingest_markdown_in_mode("document-fake", "Design", raw_text, "fake", None)
        .await
        .unwrap();
    assert_eq!(second.root_node_id, first.root_node_id);
    assert_eq!(second.node_count, first.node_count);
    assert_eq!(second.edge_count, first.edge_count);
    assert_eq!(
        document_records(&backend, "gke_nodes", "document-fake")
            .await
            .len(),
        first.node_count
    );
}

#[tokio::test]
async fn parser_ingest_provider_mode_without_provider_config_fails_closed() {
    let backend = common::backend();
    let parser = parser(backend.clone());
    let raw_text = "# Alpha\n\nBody paragraph.";

    let error = parser
        .ingest_markdown_in_mode("document-openai", "Design", raw_text, "openai", None)
        .await
        .unwrap_err();
    assert!(matches!(error, DocumentParserError::Parse(_)));
    assert!(
        document_records(&backend, "gke_nodes", "document-openai")
            .await
            .is_empty()
    );
    assert!(
        document_records(&backend, "gke_edges", "document-openai")
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn parser_ingest_unknown_mode_rejected_without_writes() {
    let backend = common::backend();
    let parser = parser(backend.clone());
    let raw_text = "# Alpha\n\nBody paragraph.";

    let error = parser
        .ingest_markdown_in_mode("document-unknown", "Design", raw_text, "quantum", None)
        .await
        .unwrap_err();
    assert!(matches!(error, DocumentParserError::Parse(_)));
    assert!(
        document_records(&backend, "gke_nodes", "document-unknown")
            .await
            .is_empty()
    );
    assert!(
        document_records(&backend, "gke_edges", "document-unknown")
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn attachment_markdown_flows_into_parser_with_atomic_lineage() {
    let backend = common::backend();
    let parser = parser(backend.clone());
    let attachments = KogwistarAttachmentStore::new(backend.clone(), "workspace-a");
    let raw_text = "# Alpha\n\nAttachment paragraph.";
    let file_id = attachments
        .upload_markdown_document("thread-a", "design.md", raw_text)
        .await
        .unwrap();

    let report = parser.ingest_markdown_attachment(&file_id).await.unwrap();
    assert!(report.node_count >= 2);
    assert_eq!(report.edge_count, report.node_count);
    let nodes = document_records(&backend, "gke_nodes", &file_id).await;
    let edges = document_records(&backend, "gke_edges", &file_id).await;
    assert_eq!(nodes.len(), report.node_count);
    assert_eq!(edges.len(), report.edge_count);
    assert!(nodes.iter().all(|record| {
        record
            .metadata
            .get("source_attachment_id")
            .and_then(|value| value.as_str())
            == Some(file_id.as_str())
    }));
    let lineage = edges
        .iter()
        .find(|record| {
            record
                .metadata
                .get("relation")
                .and_then(|value| value.as_str())
                == Some("derived_from_attachment")
        })
        .expect("parsed root must link to its source attachment");
    assert_eq!(
        lineage
            .metadata
            .get("source_node_id")
            .and_then(|value| value.as_str()),
        Some(report.root_node_id.as_str())
    );
    assert!(
        lineage
            .metadata
            .get("target_node_id")
            .and_then(|value| value.as_str())
            .is_some_and(|id| id.starts_with("codex.attachment:"))
    );

    let resolved = attachments
        .resolve(ResolveRequest {
            file_id: &file_id,
            tags: Default::default(),
            download_url_ttl: None,
        })
        .await
        .unwrap();
    assert_eq!(resolved.mime_type.as_deref(), Some("text/markdown"));
    assert_eq!(resolved.file_name.as_deref(), Some("design.md"));
}

#[tokio::test]
async fn attachment_parser_rejects_missing_and_non_markdown_without_writes() {
    let backend = common::backend();
    let parser = parser(backend.clone());
    let attachments = KogwistarAttachmentStore::new(backend.clone(), "workspace-a");

    let missing = parser
        .ingest_markdown_attachment("kogwistar:attachment:missing")
        .await
        .unwrap_err();
    assert!(matches!(missing, DocumentParserError::Attachment(_)));

    let invalid_name = attachments
        .upload_markdown_document("thread-a", "design.txt", "# Alpha")
        .await
        .unwrap_err();
    assert_eq!(
        invalid_name.kind(),
        AttachmentStoreErrorKind::InvalidAttachment
    );

    let UploadResult::File { file_id } = attachments
        .upload(UploadRequest {
            thread_id: "thread-a".to_owned(),
            ephemeral: false,
            content: UploadContent::Image {
                file_name: Some("pixel.png".to_owned()),
                tags: Default::default(),
                data: vec![0, 1, 2, 3],
            },
        })
        .await
        .unwrap()
    else {
        panic!("persistent upload must return a file id");
    };
    let error = parser
        .ingest_markdown_attachment(&file_id)
        .await
        .unwrap_err();
    assert!(matches!(error, DocumentParserError::Attachment(_)));
    assert!(
        document_records(&backend, "gke_nodes", &file_id)
            .await
            .is_empty()
    );
    assert!(
        document_records(&backend, "gke_edges", &file_id)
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
