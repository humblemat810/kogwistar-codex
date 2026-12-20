use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use codex_attachment_store::{
    AttachmentMetadata, AttachmentStore, AttachmentStoreError, AttachmentStoreErrorKind,
    AttachmentStoreResult, AudioMetadata, FormatSpecificMetadata, ImageMetadata,
    IsResolvableFuture, ResolveFuture, ResolveRequest, UploadContent, UploadFuture, UploadRequest,
    UploadResult,
};
use kogwistar_store::{GraphMutationStore, GraphRecord, GraphScope, StoreError};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::store::{NODES_TABLE, is_tombstoned, metadata, mutation, read_records, scope};

const ATTACHMENT_KIND: &str = "codex.attachment";
const FILE_ID_PREFIX: &str = "kogwistar:attachment:";
const MAX_MARKDOWN_BYTES: usize = 8 * 1024 * 1024;

pub struct KogwistarAttachmentStore<S> {
    store: Arc<S>,
    scope: GraphScope,
}

pub(crate) struct MarkdownAttachment {
    pub(crate) record_id: String,
    pub(crate) file_id: String,
    pub(crate) title: String,
    pub(crate) text: String,
}

impl<S> Clone for KogwistarAttachmentStore<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            scope: self.scope.clone(),
        }
    }
}

impl<S> KogwistarAttachmentStore<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            scope: scope(&workspace_id.into()),
        }
    }
}

impl<S: GraphMutationStore> KogwistarAttachmentStore<S> {
    pub async fn upload_markdown_document(
        &self,
        thread_id: &str,
        file_name: &str,
        text: &str,
    ) -> AttachmentStoreResult<String> {
        if !is_markdown_file_name(file_name) || text.trim().is_empty() {
            return Err(invalid_attachment(
                "Markdown documents require a .md or .markdown name and non-empty text",
            ));
        }
        if text.len() > MAX_MARKDOWN_BYTES {
            return Err(invalid_attachment(
                "Markdown document exceeds the size limit",
            ));
        }
        let raw_id = Uuid::now_v7().to_string();
        let file_id = format!("{FILE_ID_PREFIX}{raw_id}");
        let data = text.as_bytes();
        let record = GraphRecord {
            id: format!("codex.attachment:{raw_id}"),
            document: Some(BASE64_STANDARD.encode(data)),
            metadata: metadata([
                ("codex_kind".to_owned(), json!(ATTACHMENT_KIND)),
                ("file_id".to_owned(), json!(file_id)),
                ("file_name".to_owned(), json!(file_name)),
                (
                    "digest".to_owned(),
                    json!(format!("{:x}", md5::compute(data))),
                ),
                ("size_bytes".to_owned(), json!(data.len() as u64)),
                ("mime_type".to_owned(), json!("text/markdown")),
                ("format_kind".to_owned(), json!("document")),
                ("thread_id".to_owned(), json!(thread_id)),
            ]),
            embedding: None,
        };
        self.store
            .apply_graph_mutation(mutation(&self.scope, "node", "REPLACE", record))
            .await
            .map_err(backend_error)?;
        Ok(file_id)
    }

    pub(crate) async fn read_markdown_document(
        &self,
        file_id: &str,
    ) -> AttachmentStoreResult<MarkdownAttachment> {
        let record = self.find_attachment(file_id).await?.ok_or_else(|| {
            AttachmentStoreError::new(
                AttachmentStoreErrorKind::NotFound,
                "Markdown attachment was not found",
            )
        })?;
        let file_name = string_metadata(&record, "file_name");
        if string_metadata(&record, "format_kind").as_deref() != Some("document")
            || string_metadata(&record, "mime_type").as_deref() != Some("text/markdown")
            || string_metadata(&record, "file_id").as_deref() != Some(file_id)
            || !file_name.as_deref().is_some_and(is_markdown_file_name)
        {
            return Err(invalid_attachment(
                "attachment is not a valid Markdown document",
            ));
        }
        let encoded = record
            .document
            .as_deref()
            .ok_or_else(|| invalid_attachment("Markdown attachment has no document bytes"))?;
        let data = BASE64_STANDARD
            .decode(encoded)
            .map_err(|_| invalid_attachment("Markdown attachment is not valid base64"))?;
        let expected_digest = format!("{:x}", md5::compute(&data));
        if data.len() > MAX_MARKDOWN_BYTES
            || record.metadata.get("size_bytes").and_then(Value::as_u64) != Some(data.len() as u64)
            || string_metadata(&record, "digest").as_deref() != Some(expected_digest.as_str())
        {
            return Err(invalid_attachment(
                "Markdown attachment size or digest does not match its metadata",
            ));
        }
        let text = String::from_utf8(data)
            .map_err(|_| invalid_attachment("Markdown attachment is not valid UTF-8"))?;
        Ok(MarkdownAttachment {
            record_id: record.id,
            file_id: file_id.to_owned(),
            title: file_name.expect("validated Markdown file name"),
            text,
        })
    }

    async fn find_attachment(&self, file_id: &str) -> AttachmentStoreResult<Option<GraphRecord>> {
        let Some(raw_id) = file_id.strip_prefix(FILE_ID_PREFIX) else {
            return Ok(None);
        };
        let record_id = format!("codex.attachment:{raw_id}");
        let records = read_records(
            self.store.as_ref(),
            &self.scope,
            NODES_TABLE,
            Some(vec![record_id]),
        )
        .await
        .map_err(backend_error)?;
        Ok(records.into_iter().find(|record| {
            !is_tombstoned(record)
                && record.metadata.get("codex_kind").and_then(Value::as_str)
                    == Some(ATTACHMENT_KIND)
        }))
    }
}

impl<S: GraphMutationStore> AttachmentStore for KogwistarAttachmentStore<S> {
    fn upload(&self, request: UploadRequest) -> UploadFuture<'_> {
        Box::pin(async move {
            let (file_name, tags, data, format_kind) = match request.content {
                UploadContent::Image {
                    file_name,
                    tags,
                    data,
                } => (file_name, tags, data, "image"),
                UploadContent::ToolAudio {
                    declared_mime_type,
                    data,
                } => (
                    None,
                    HashMap::from([("mime_type".to_owned(), declared_mime_type)]),
                    data,
                    "audio",
                ),
                UploadContent::Markdown {
                    file_name,
                    tags,
                    content,
                } => (Some(file_name), tags, content.into_bytes(), "document"),
            };
            if request.ephemeral {
                return Ok(UploadResult::Inline { bytes: data });
            }
            let raw_id = Uuid::now_v7().to_string();
            let file_id = format!("{FILE_ID_PREFIX}{raw_id}");
            let mime_type = infer_mime_type(file_name.as_deref(), &tags, format_kind);
            let digest = format!("{:x}", md5::compute(&data));
            let record = GraphRecord {
                id: format!("codex.attachment:{raw_id}"),
                document: Some(BASE64_STANDARD.encode(&data)),
                metadata: metadata([
                    ("codex_kind".to_owned(), json!(ATTACHMENT_KIND)),
                    ("file_id".to_owned(), json!(file_id)),
                    ("file_name".to_owned(), json!(file_name)),
                    ("digest".to_owned(), json!(digest)),
                    ("size_bytes".to_owned(), json!(data.len() as u64)),
                    ("mime_type".to_owned(), json!(mime_type)),
                    ("format_kind".to_owned(), json!(format_kind)),
                    ("thread_id".to_owned(), json!(request.thread_id)),
                ]),
                embedding: None,
            };
            self.store
                .apply_graph_mutation(mutation(&self.scope, "node", "REPLACE", record))
                .await
                .map_err(backend_error)?;
            Ok(UploadResult::File { file_id })
        })
    }

    fn resolve<'a>(&'a self, request: ResolveRequest<'a>) -> ResolveFuture<'a> {
        Box::pin(async move {
            let record = self
                .find_attachment(request.file_id)
                .await?
                .ok_or_else(|| {
                    AttachmentStoreError::new(
                        AttachmentStoreErrorKind::NotFound,
                        format!("attachment `{}` was not found", request.file_id),
                    )
                })?;
            let encoded = record.document.as_deref().unwrap_or_default();
            let mime_type = string_metadata(&record, "mime_type");
            let file_url = request.download_url_ttl.map(|_| {
                format!(
                    "data:{};base64,{}",
                    mime_type.as_deref().unwrap_or("application/octet-stream"),
                    encoded
                )
            });
            let format_specific = match string_metadata(&record, "format_kind").as_deref() {
                Some("image") => Some(FormatSpecificMetadata::Image(ImageMetadata::default())),
                Some("audio") => Some(FormatSpecificMetadata::Audio(AudioMetadata::default())),
                _ => None,
            };
            Ok(AttachmentMetadata {
                file_name: optional_string_metadata(&record, "file_name"),
                digest: string_metadata(&record, "digest"),
                size_bytes: record.metadata.get("size_bytes").and_then(Value::as_u64),
                mime_type,
                format_specific,
                file_url,
            })
        })
    }

    fn is_resolvable<'a>(&'a self, file_id: &'a str) -> IsResolvableFuture<'a> {
        Box::pin(async move {
            if !file_id.starts_with(FILE_ID_PREFIX) {
                return true;
            }
            match self.find_attachment(file_id).await {
                Ok(record) => record.is_some(),
                Err(_) => true,
            }
        })
    }
}

fn infer_mime_type(
    file_name: Option<&str>,
    tags: &HashMap<String, String>,
    format_kind: &str,
) -> String {
    if let Some(mime_type) = tags.get("mime_type") {
        return mime_type.clone();
    }
    let extension = file_name
        .and_then(|name| name.rsplit_once('.'))
        .map(|(_, extension)| extension.to_ascii_lowercase());
    match (format_kind, extension.as_deref()) {
        (_, Some("png")) => "image/png".to_owned(),
        (_, Some("jpg" | "jpeg")) => "image/jpeg".to_owned(),
        (_, Some("gif")) => "image/gif".to_owned(),
        (_, Some("webp")) => "image/webp".to_owned(),
        ("document", Some("md" | "markdown")) => "text/markdown".to_owned(),
        ("audio", _) => "application/octet-stream".to_owned(),
        _ => "application/octet-stream".to_owned(),
    }
}

fn string_metadata(record: &GraphRecord, key: &str) -> Option<String> {
    record
        .metadata
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn optional_string_metadata(record: &GraphRecord, key: &str) -> Option<String> {
    record
        .metadata
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn is_markdown_file_name(file_name: &str) -> bool {
    file_name
        .rsplit_once('.')
        .map(|(_, extension)| {
            extension.eq_ignore_ascii_case("md") || extension.eq_ignore_ascii_case("markdown")
        })
        .unwrap_or(false)
}

fn invalid_attachment(message: impl Into<String>) -> AttachmentStoreError {
    AttachmentStoreError::new(AttachmentStoreErrorKind::InvalidAttachment, message)
}

fn backend_error(error: StoreError) -> AttachmentStoreError {
    AttachmentStoreError::new(AttachmentStoreErrorKind::Backend, error.to_string())
}
