mod common;

use std::collections::HashMap;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use codex_attachment_store::{
    AttachmentStore, AttachmentStoreErrorKind, FormatSpecificMetadata, ResolveRequest,
    UploadContent, UploadRequest, UploadResult,
};
use kogwistar_codex::KogwistarAttachmentStore;

use common::backend;

#[tokio::test]
async fn persistent_image_upload_resolves_metadata_and_bytes() {
    let store = KogwistarAttachmentStore::new(backend(), "workspace-a");
    let bytes = b"not-really-a-png".to_vec();
    let result = store
        .upload(UploadRequest {
            thread_id: "thread-a".to_owned(),
            ephemeral: false,
            content: UploadContent::Image {
                file_name: Some("evidence.png".to_owned()),
                tags: HashMap::new(),
                data: bytes.clone(),
            },
        })
        .await
        .unwrap();
    let UploadResult::File { file_id } = result else {
        panic!("persistent upload must return a file reference");
    };

    let metadata = store
        .resolve(ResolveRequest {
            file_id: &file_id,
            tags: HashMap::new(),
            download_url_ttl: None,
        })
        .await
        .unwrap();
    assert_eq!(metadata.file_name.as_deref(), Some("evidence.png"));
    assert_eq!(metadata.mime_type.as_deref(), Some("image/png"));
    assert_eq!(metadata.size_bytes, Some(bytes.len() as u64));
    assert_eq!(
        metadata.digest.as_deref(),
        Some(format!("{:x}", md5::compute(&bytes)).as_str())
    );
    assert!(matches!(
        metadata.format_specific,
        Some(FormatSpecificMetadata::Image(_))
    ));
    assert!(metadata.file_url.is_none());

    let with_url = store
        .resolve(ResolveRequest {
            file_id: &file_id,
            tags: HashMap::new(),
            download_url_ttl: Some(Duration::from_secs(60)),
        })
        .await
        .unwrap();
    let encoded = with_url
        .file_url
        .unwrap()
        .split_once(',')
        .unwrap()
        .1
        .to_owned();
    assert_eq!(BASE64_STANDARD.decode(encoded).unwrap(), bytes);
}

#[tokio::test]
async fn ephemeral_upload_stays_inline_and_missing_references_fail_closed() {
    let store = KogwistarAttachmentStore::new(backend(), "workspace-a");
    let bytes = b"ephemeral".to_vec();
    let result = store
        .upload(UploadRequest {
            thread_id: "thread-a".to_owned(),
            ephemeral: true,
            content: UploadContent::Image {
                file_name: None,
                tags: HashMap::new(),
                data: bytes.clone(),
            },
        })
        .await
        .unwrap();
    assert!(matches!(result, UploadResult::Inline { bytes: returned } if returned == bytes));

    let missing = "kogwistar:attachment:00000000-0000-0000-0000-000000000000";
    assert!(!store.is_resolvable(missing).await);
    assert!(store.is_resolvable("provider-owned-file-id").await);
    let error = store
        .resolve(ResolveRequest {
            file_id: missing,
            tags: HashMap::new(),
            download_url_ttl: None,
        })
        .await
        .unwrap_err();
    assert_eq!(error.kind(), AttachmentStoreErrorKind::NotFound);
}

#[tokio::test]
async fn tool_audio_preserves_declared_mime_type() {
    let store = KogwistarAttachmentStore::new(backend(), "workspace-a");
    let result = store
        .upload(UploadRequest {
            thread_id: "thread-a".to_owned(),
            ephemeral: false,
            content: UploadContent::ToolAudio {
                declared_mime_type: "audio/wav".to_owned(),
                data: b"RIFF".to_vec(),
            },
        })
        .await
        .unwrap();
    let UploadResult::File { file_id } = result else {
        panic!("persistent upload must return a file reference");
    };
    let metadata = store
        .resolve(ResolveRequest {
            file_id: &file_id,
            tags: HashMap::new(),
            download_url_ttl: None,
        })
        .await
        .unwrap();
    assert_eq!(metadata.mime_type.as_deref(), Some("audio/wav"));
    assert!(matches!(
        metadata.format_specific,
        Some(FormatSpecificMetadata::Audio(_))
    ));
}
