use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use codex_attachment_store::AttachmentStoreError;
use kogwistar_store::{GraphMutationStore, GraphRecord, GraphScope};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::attachment_store::{KogwistarAttachmentStore, MarkdownAttachment};
use crate::store::{metadata, mutation, scope};

pub const PARSER_REVISION: &str = "92b8f80088a435d104c561d032b8390376c3a095";
const DOCUMENT_NODE_KIND: &str = "codex.document_node";
const DOCUMENT_EDGE_KIND: &str = "codex.document_edge";
const PARSER_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HydratedTextPointer {
    pub source_cluster_id: String,
    pub start_char: i64,
    pub end_char: i64,
    pub verbatim_text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_delimiter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_delimiter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation_method: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SemanticNode {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    #[serde(default = "default_node_type")]
    pub node_type: String,
    pub title: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub total_content_pointers: Vec<HydratedTextPointer>,
    #[serde(default)]
    pub aggregate_content_pointers: Vec<HydratedTextPointer>,
    #[serde(default)]
    pub child_nodes: Vec<SemanticNode>,
    #[serde(default)]
    pub level_from_root: u64,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParsedDocument {
    pub semantic_tree: SemanticNode,
    pub diagnostics: Value,
    #[serde(default)]
    pub source_pages: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PageIndexProviderConfig {
    pub provider: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key_env: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<f64>,
}

#[derive(Debug, Error)]
pub enum DocumentParserError {
    #[error("document parser failed: {0}")]
    Parse(String),
    #[error("document parser output validation failed: {0}")]
    Validation(String),
    #[error(transparent)]
    Attachment(#[from] AttachmentStoreError),
    #[error("document governance failed: {0}")]
    Governance(String),
    #[error("document graph store failed: {0}")]
    Store(String),
}

#[derive(Debug, Clone, Serialize)]
pub struct DocumentIngestReport {
    pub root_node_id: String,
    pub node_count: usize,
    pub edge_count: usize,
    pub source_sha256: String,
    pub diagnostics: Value,
}

pub struct KogwistarDocumentParser<S> {
    pub(crate) store: Arc<S>,
    pub(crate) scope: GraphScope,
    pub(crate) attachments: KogwistarAttachmentStore<S>,
    parser_binary: PathBuf,
}

impl<S> KogwistarDocumentParser<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        let workspace_id = workspace_id.into();
        let attachments = KogwistarAttachmentStore::new(Arc::clone(&store), workspace_id.clone());
        Self {
            store,
            scope: scope(&workspace_id),
            attachments,
            parser_binary: default_parser_binary(),
        }
    }

    pub fn with_parser_binary(
        store: Arc<S>,
        workspace_id: impl Into<String>,
        parser_binary: impl Into<PathBuf>,
    ) -> Self {
        let workspace_id = workspace_id.into();
        let attachments = KogwistarAttachmentStore::new(Arc::clone(&store), workspace_id.clone());
        Self {
            store,
            scope: scope(&workspace_id),
            attachments,
            parser_binary: parser_binary.into(),
        }
    }

    pub async fn parse_markdown(
        &self,
        document_id: &str,
        title: &str,
        raw_text: &str,
    ) -> Result<ParsedDocument, DocumentParserError> {
        parse_markdown_at(
            &self.parser_binary,
            document_id,
            title,
            raw_text,
            "heuristic",
            None,
        )
        .await
    }
}

impl<S: GraphMutationStore> KogwistarDocumentParser<S> {
    pub async fn ingest_markdown(
        &self,
        document_id: &str,
        title: &str,
        raw_text: &str,
    ) -> Result<DocumentIngestReport, DocumentParserError> {
        let parsed = parse_markdown_at(
            &self.parser_binary,
            document_id,
            title,
            raw_text,
            "heuristic",
            None,
        )
        .await?;
        self.ingest_parsed(document_id, raw_text, parsed, None)
            .await
    }

    pub async fn ingest_parsed_markdown(
        &self,
        document_id: &str,
        raw_text: &str,
        parsed: ParsedDocument,
    ) -> Result<DocumentIngestReport, DocumentParserError> {
        self.ingest_parsed(document_id, raw_text, parsed, None)
            .await
    }

    pub async fn ingest_markdown_in_mode(
        &self,
        document_id: &str,
        title: &str,
        raw_text: &str,
        mode: &str,
        provider: Option<&PageIndexProviderConfig>,
    ) -> Result<DocumentIngestReport, DocumentParserError> {
        let parsed = parse_markdown_at(
            &self.parser_binary,
            document_id,
            title,
            raw_text,
            mode,
            provider,
        )
        .await?;
        self.ingest_parsed(document_id, raw_text, parsed, None)
            .await
    }

    pub async fn ingest_markdown_attachment(
        &self,
        file_id: &str,
    ) -> Result<DocumentIngestReport, DocumentParserError> {
        let attachment = self.attachments.read_markdown_document(file_id).await?;
        let parsed = parse_markdown_at(
            &self.parser_binary,
            &attachment.file_id,
            &attachment.title,
            &attachment.text,
            "heuristic",
            None,
        )
        .await?;
        self.ingest_parsed(
            &attachment.file_id,
            &attachment.text,
            parsed,
            Some(&attachment),
        )
        .await
    }

    async fn ingest_parsed(
        &self,
        document_id: &str,
        raw_text: &str,
        parsed: ParsedDocument,
        attachment: Option<&MarkdownAttachment>,
    ) -> Result<DocumentIngestReport, DocumentParserError> {
        if document_id.trim().is_empty() || raw_text.trim().is_empty() {
            return Err(DocumentParserError::Validation(
                "document_id and raw_text must be non-empty".to_owned(),
            ));
        }
        if parsed.semantic_tree.node_type != "DOCUMENT_ROOT" {
            return Err(DocumentParserError::Validation(
                "root node must be DOCUMENT_ROOT".to_owned(),
            ));
        }

        let pages = parsed.source_pages.clone();
        let mut nodes = Vec::new();
        let mut validation = ValidationContext {
            document_id,
            pages: &pages,
            seen_ids: BTreeSet::new(),
            pointer_count: 0,
        };
        flatten_validated(&parsed.semantic_tree, None, 0, &mut validation, &mut nodes)?;
        if validation.pointer_count == 0 {
            return Err(DocumentParserError::Validation(
                "document has no source evidence".to_owned(),
            ));
        }

        let parse_mode = parsed
            .diagnostics
            .get("assignment_mode")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let source_sha256 = source_digest(raw_text);
        let root_parser_id = parsed
            .semantic_tree
            .node_id
            .as_deref()
            .expect("validated root has an id");
        let root_node_id = graph_node_id(document_id, root_parser_id);
        let mut mutations = Vec::with_capacity(nodes.len() * 2);
        for node in &nodes {
            let parser_node_id = node.node.node_id.as_deref().expect("validated node id");
            let parent_node_id = node
                .parent_node_id
                .map(|parent_id| graph_node_id(document_id, parent_id));
            let record = GraphRecord {
                id: graph_node_id(document_id, parser_node_id),
                document: Some(
                    serde_json::to_string(node.node)
                        .map_err(|error| DocumentParserError::Validation(error.to_string()))?,
                ),
                metadata: metadata([
                    ("codex_kind".to_owned(), json!(DOCUMENT_NODE_KIND)),
                    ("schema_version".to_owned(), json!("codex.document.v1")),
                    ("document_id".to_owned(), json!(document_id)),
                    ("parser".to_owned(), json!("kg-doc-parser")),
                    ("parser_revision".to_owned(), json!(PARSER_REVISION)),
                    ("parse_mode".to_owned(), json!(parse_mode)),
                    ("parser_node_id".to_owned(), json!(parser_node_id)),
                    ("parent_node_id".to_owned(), json!(parent_node_id)),
                    ("node_type".to_owned(), json!(node.node.node_type)),
                    ("title".to_owned(), json!(node.node.title)),
                    ("source_format".to_owned(), json!("markdown")),
                    ("source_sha256".to_owned(), json!(source_sha256)),
                    (
                        "source_attachment_id".to_owned(),
                        json!(attachment.map(|attachment| attachment.file_id.as_str())),
                    ),
                    (
                        "source_span_count".to_owned(),
                        json!(
                            node.node.total_content_pointers.len()
                                + node.node.aggregate_content_pointers.len()
                        ),
                    ),
                ]),
                embedding: None,
            };
            mutations.push(mutation(&self.scope, "node", "REPLACE", record));
        }
        for node in &nodes {
            let Some(parent_node_id) = node.parent_node_id else {
                continue;
            };
            let parser_node_id = node.node.node_id.as_deref().expect("validated node id");
            let source_node_id = graph_node_id(document_id, parent_node_id);
            let target_node_id = graph_node_id(document_id, parser_node_id);
            let edge_id = graph_edge_id(document_id, parent_node_id, parser_node_id);
            let record = GraphRecord {
                id: edge_id,
                document: None,
                metadata: metadata([
                    ("codex_kind".to_owned(), json!(DOCUMENT_EDGE_KIND)),
                    ("schema_version".to_owned(), json!("codex.document.v1")),
                    ("document_id".to_owned(), json!(document_id)),
                    ("parser".to_owned(), json!("kg-doc-parser")),
                    ("parser_revision".to_owned(), json!(PARSER_REVISION)),
                    ("parse_mode".to_owned(), json!(parse_mode)),
                    ("source_node_id".to_owned(), json!(source_node_id)),
                    ("target_node_id".to_owned(), json!(target_node_id)),
                    ("relation".to_owned(), json!("contains")),
                    ("source_format".to_owned(), json!("markdown")),
                    ("source_sha256".to_owned(), json!(source_sha256)),
                    (
                        "source_attachment_id".to_owned(),
                        json!(attachment.map(|attachment| attachment.file_id.as_str())),
                    ),
                ]),
                embedding: None,
            };
            mutations.push(mutation(&self.scope, "edge", "REPLACE", record));
        }
        if let Some(attachment) = attachment {
            let record = GraphRecord {
                id: graph_attachment_edge_id(document_id, &attachment.record_id),
                document: None,
                metadata: metadata([
                    ("codex_kind".to_owned(), json!(DOCUMENT_EDGE_KIND)),
                    ("schema_version".to_owned(), json!("codex.document.v1")),
                    ("document_id".to_owned(), json!(document_id)),
                    ("parser".to_owned(), json!("kg-doc-parser")),
                    ("parser_revision".to_owned(), json!(PARSER_REVISION)),
                    ("parse_mode".to_owned(), json!(parse_mode)),
                    ("source_node_id".to_owned(), json!(root_node_id)),
                    ("target_node_id".to_owned(), json!(attachment.record_id)),
                    ("relation".to_owned(), json!("derived_from_attachment")),
                    ("source_format".to_owned(), json!("markdown")),
                    ("source_sha256".to_owned(), json!(source_sha256)),
                    ("source_attachment_id".to_owned(), json!(attachment.file_id)),
                ]),
                embedding: None,
            };
            mutations.push(mutation(&self.scope, "edge", "REPLACE", record));
        }
        let edge_count = nodes.len().saturating_sub(1) + usize::from(attachment.is_some());
        self.store
            .apply_graph_mutations_atomic(mutations)
            .await
            .map_err(|error| DocumentParserError::Store(error.to_string()))?;
        Ok(DocumentIngestReport {
            root_node_id,
            node_count: nodes.len(),
            edge_count,
            source_sha256,
            diagnostics: parsed.diagnostics,
        })
    }
}

fn default_node_type() -> String {
    "TEXT_FLOW".to_owned()
}

fn default_parser_binary() -> PathBuf {
    std::env::var_os("KOGWISTAR_CODEX_PARSER_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("kogwistar-codex-parser-worker"))
}

async fn parse_markdown_at(
    parser_binary: &Path,
    document_id: &str,
    title: &str,
    raw_text: &str,
    mode: &str,
    provider: Option<&PageIndexProviderConfig>,
) -> Result<ParsedDocument, DocumentParserError> {
    let mut payload = json!({
        "document_id": document_id,
        "title": title,
        "raw_text": raw_text,
        "mode": mode,
    });
    if let Some(provider) = provider {
        let value = serde_json::to_value(provider)
            .map_err(|error| DocumentParserError::Parse(error.to_string()))?;
        payload["provider"] = value;
    }
    let request = serde_json::to_vec(&payload)
        .map_err(|error| DocumentParserError::Parse(error.to_string()))?;
    let mut child = Command::new(parser_binary)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| DocumentParserError::Parse(error.to_string()))?;
    child
        .stdin
        .take()
        .expect("piped parser stdin")
        .write_all(&request)
        .await
        .map_err(|error| DocumentParserError::Parse(error.to_string()))?;
    let output = tokio::time::timeout(PARSER_TIMEOUT, child.wait_with_output())
        .await
        .map_err(|_| DocumentParserError::Parse("parser worker timed out".to_owned()))?
        .map_err(|error| DocumentParserError::Parse(error.to_string()))?;
    if !output.status.success() {
        return Err(DocumentParserError::Parse(format!(
            "parser worker exited with {}",
            output.status
        )));
    }
    serde_json::from_slice(&output.stdout)
        .map_err(|error| DocumentParserError::Validation(error.to_string()))
}

struct FlatNode<'a> {
    node: &'a SemanticNode,
    parent_node_id: Option<&'a str>,
}

struct ValidationContext<'a> {
    document_id: &'a str,
    pages: &'a [String],
    seen_ids: BTreeSet<String>,
    pointer_count: usize,
}

fn flatten_validated<'a>(
    node: &'a SemanticNode,
    parent: Option<&'a SemanticNode>,
    expected_level: u64,
    context: &mut ValidationContext<'_>,
    output: &mut Vec<FlatNode<'a>>,
) -> Result<(), DocumentParserError> {
    let node_id = node.node_id.as_deref().ok_or_else(|| {
        DocumentParserError::Validation("semantic node is missing node_id".to_owned())
    })?;
    if !context.seen_ids.insert(node_id.to_owned()) {
        return Err(DocumentParserError::Validation(format!(
            "duplicate semantic node id {node_id}"
        )));
    }
    let expected_parent_id = parent.and_then(|parent| parent.node_id.as_deref());
    if node.parent_id.as_deref() != expected_parent_id {
        return Err(DocumentParserError::Validation(format!(
            "semantic node {node_id} has an invalid parent_id"
        )));
    }
    if node.level_from_root != expected_level {
        return Err(DocumentParserError::Validation(format!(
            "semantic node {node_id} has an invalid level_from_root"
        )));
    }
    for pointer in node
        .total_content_pointers
        .iter()
        .chain(&node.aggregate_content_pointers)
    {
        validate_pointer(pointer, context.document_id, context.pages)?;
        context.pointer_count += 1;
    }
    output.push(FlatNode {
        node,
        parent_node_id: expected_parent_id,
    });
    for child in &node.child_nodes {
        flatten_validated(child, Some(node), expected_level + 1, context, output)?;
    }
    Ok(())
}

fn validate_pointer(
    pointer: &HydratedTextPointer,
    document_id: &str,
    pages: &[String],
) -> Result<(), DocumentParserError> {
    let prefix = format!("{document_id}:page:");
    let page_number = pointer
        .source_cluster_id
        .strip_prefix(&prefix)
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|page_number| *page_number > 0)
        .ok_or_else(|| {
            DocumentParserError::Validation(
                "source pointer has an invalid source_cluster_id".to_owned(),
            )
        })?;
    let page = pages.get(page_number - 1).ok_or_else(|| {
        DocumentParserError::Validation("source pointer page is out of range".to_owned())
    })?;
    let start = usize::try_from(pointer.start_char).map_err(|_| {
        DocumentParserError::Validation("source pointer start is negative".to_owned())
    })?;
    let end = usize::try_from(pointer.end_char).map_err(|_| {
        DocumentParserError::Validation("source pointer end is negative".to_owned())
    })?;
    if end < start || end >= page.chars().count() {
        return Err(DocumentParserError::Validation(
            "source pointer range is out of bounds".to_owned(),
        ));
    }
    let actual = page
        .chars()
        .skip(start)
        .take(end - start + 1)
        .collect::<String>();
    if actual != pointer.verbatim_text {
        return Err(DocumentParserError::Validation(
            "source pointer text does not match the source".to_owned(),
        ));
    }
    Ok(())
}

fn source_digest(raw_text: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(raw_text.as_bytes());
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn graph_node_id(document_id: &str, parser_node_id: &str) -> String {
    graph_id("codex.document.node", &[document_id, parser_node_id])
}

fn graph_edge_id(document_id: &str, parent_node_id: &str, child_node_id: &str) -> String {
    graph_id(
        "codex.document.edge",
        &[document_id, parent_node_id, child_node_id],
    )
}

fn graph_attachment_edge_id(document_id: &str, attachment_record_id: &str) -> String {
    graph_id(
        "codex.document.attachment_edge",
        &[document_id, attachment_record_id],
    )
}

fn graph_id(kind: &str, parts: &[&str]) -> String {
    let mut digest = Sha256::new();
    digest.update(kind.as_bytes());
    for part in parts {
        digest.update([0x1f]);
        digest.update(part.as_bytes());
    }
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
