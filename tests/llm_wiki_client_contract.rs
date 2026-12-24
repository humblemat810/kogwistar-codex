mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use codex_protocol::models::{ContentItem, ResponseItem};
use codex_rollout::{ResponseItemEnvelope, RolloutItem};
use codex_thread_store::{AppendThreadItemsParams, ThreadStore};
use kogwistar_codex::{
    HistoryEmbedder, HistoryMemoryError, KogwistarHistoryMemory, KogwistarMemoryPipeline,
    KogwistarThreadStore, LlmWikiMemoryClient, MemoryAccessGate, MemoryPipelineError,
};
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ContentBlock, JsonObject, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
};
use serde_json::json;

#[derive(Clone, Default)]
struct MockMemoryHandler {
    calls: Arc<Mutex<Vec<(String, JsonObject)>>>,
    fail: bool,
    review_records: Option<serde_json::Value>,
}

impl ServerHandler for MockMemoryHandler {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        Ok(ListToolsResult::default())
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::CallToolResponse, rmcp::ErrorData> {
        if self.fail {
            return Err(rmcp::ErrorData::internal_error("wiki failure", None));
        }
        if let Some(parts) = context.extensions.get::<http::request::Parts>() {
            let authorized = parts
                .headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                == Some("Bearer secret-test");
            if !authorized {
                return Err(rmcp::ErrorData::invalid_request("missing bearer", None));
            }
        }
        let arguments = request.arguments.unwrap_or_default();
        self.calls
            .lock()
            .unwrap()
            .push((request.name.to_string(), arguments.clone()));
        let structured = if request.name.as_ref() == "memory_recall" {
            json!({
                "status": "ok",
                "workspace_id": "workspace-a",
                "verified": [{"statement": "Use Kogwistar"}],
                "inferred": [],
                "count": 1
            })
        } else if request.name.as_ref() == "memory_capture" {
            json!({
                "status": "captured",
                "workspace_id": "workspace-a",
                "records": [{"memory_id": "memory-1"}]
            })
        } else {
            if request.name.as_ref() == "memory_review" {
                if let Some(records) = &self.review_records {
                    let text = serde_json::to_string(records).unwrap();
                    let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
                    result.structured_content = Some(records.clone());
                    return Ok(result.into());
                }
                let structured = json!({
                    "status": "ok",
                    "workspace_id": "workspace-a",
                    "enabled": true,
                    "records": [{"statement": "Use Kogwistar"}],
                    "count": 1
                });
                let text = serde_json::to_string(&structured).unwrap();
                let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
                result.structured_content = Some(structured);
                return Ok(result.into());
            }
            return Err(rmcp::ErrorData::invalid_params("unknown tool", None));
        };
        let text = serde_json::to_string(&structured).unwrap();
        let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
        result.structured_content = Some(structured);
        Ok(result.into())
    }
}

async fn spawn_server(handler: MockMemoryHandler) -> (String, tokio::task::JoinHandle<()>) {
    let service = StreamableHttpService::new(
        move || Ok(handler.clone()),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default(),
    );
    let router = axum::Router::new().route_service("/mcp", service);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{address}/mcp"), server)
}

#[tokio::test]
async fn llm_wiki_client_recalls_and_captures_through_real_mcp_transport() {
    let handler = MockMemoryHandler::default();
    let calls = handler.calls.clone();
    let (endpoint, server) = spawn_server(handler).await;
    let client = LlmWikiMemoryClient::with_timeout(&endpoint, "secret-test", 1).unwrap();
    let recalled = client
        .recall("workspace-a", "Kogwistar", 4, &["repo:main".to_owned()])
        .await
        .unwrap();
    assert_eq!(recalled["count"], 1);
    assert_eq!(recalled["verified"][0]["statement"], "Use Kogwistar");
    let captured = client
        .capture(serde_json::json!({
            "workspace_id": "workspace-a",
            "statement": "Use Kogwistar",
            "rationale": "contract test",
            "confidence": "verified",
            "evidence": []
        }))
        .await
        .unwrap();
    assert_eq!(captured["status"], "captured");
    assert_eq!(captured["records"][0]["memory_id"], "memory-1");
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0, "memory_recall");
    assert_eq!(calls[0].1["workspace_id"], "workspace-a");
    assert_eq!(calls[0].1["query_text"], "Kogwistar");
    assert_eq!(calls[0].1["limit"], 4);
    assert_eq!(calls[0].1["stream_ids"][0], "repo:main");
    assert_eq!(calls[1].0, "memory_capture");
    drop(calls);
    server.abort();
}

#[tokio::test]
async fn llm_wiki_client_surfaces_tool_and_transport_errors() {
    let handler = MockMemoryHandler {
        fail: true,
        ..MockMemoryHandler::default()
    };
    let (endpoint, server) = spawn_server(handler).await;
    let client = LlmWikiMemoryClient::with_timeout(&endpoint, "secret-test", 1).unwrap();
    assert!(client.recall("workspace-a", "x", 1, &[]).await.is_err());
    server.abort();
    let _ = server.await;
    assert!(client.recall("workspace-a", "x", 1, &[]).await.is_err());
}

#[tokio::test]
async fn llm_wiki_client_review_forwards_filters_and_returns_records() {
    let handler = MockMemoryHandler::default();
    let calls = handler.calls.clone();
    let (endpoint, server) = spawn_server(handler).await;
    let client = LlmWikiMemoryClient::with_timeout(&endpoint, "secret-test", 1).unwrap();
    let reviewed = client
        .review(
            "workspace-a",
            Some("finding"),
            Some("verified"),
            Some("candidate"),
            3,
            &["repo:main".to_owned()],
        )
        .await
        .unwrap();
    assert_eq!(reviewed["count"], 1);
    assert_eq!(reviewed["records"][0]["statement"], "Use Kogwistar");
    let calls = calls.lock().unwrap();
    assert_eq!(calls[0].0, "memory_review");
    assert_eq!(calls[0].1["workspace_id"], "workspace-a");
    assert_eq!(calls[0].1["kind"], "finding");
    assert_eq!(calls[0].1["confidence"], "verified");
    assert_eq!(calls[0].1["lifecycle_status"], "candidate");
    assert_eq!(calls[0].1["limit"], 3);
    assert_eq!(calls[0].1["stream_ids"][0], "repo:main");
    drop(calls);
    server.abort();
}

struct KeywordEmbedder;

#[async_trait]
impl HistoryEmbedder for KeywordEmbedder {
    async fn embed(&self, _text: &str) -> Result<Vec<f32>, HistoryMemoryError> {
        Ok(vec![0.0, 0.0, 1.0])
    }
}

#[tokio::test]
async fn memory_pipeline_extracts_bounded_evidence_and_captures() {
    let backend = common::backend();
    let thread = common::thread_id(730);
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    threads
        .create_thread(common::create_thread_params(thread))
        .await
        .unwrap();
    let text = "use kogwistar ".repeat(100);
    threads
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::ResponseItem(ResponseItemEnvelope {
                item: ResponseItem::Message {
                    status: None,
                    encrypted_content: None,
                    id: None,
                    role: "user".to_owned(),
                    content: vec![ContentItem::InputText { text }],
                    phase: None,
                    internal_chat_message_metadata_passthrough: None,
                },
                metadata: None,
            })],
        })
        .await
        .unwrap();
    let handler = MockMemoryHandler::default();
    let calls = handler.calls.clone();
    let (endpoint, server) = spawn_server(handler).await;
    let client = LlmWikiMemoryClient::with_timeout(&endpoint, "secret-test", 1).unwrap();
    let pipeline =
        KogwistarMemoryPipeline::new(backend, "workspace-a", Arc::new(KeywordEmbedder), client);
    let captured = pipeline.extract_thread(thread).await.unwrap();
    assert_eq!(captured["status"], "captured");
    let calls = calls.lock().unwrap();
    let record = &calls[0].1;
    assert_eq!(record["workspace_id"], "workspace-a");
    assert_eq!(record["session_id"], thread.to_string());
    assert_eq!(record["kind"], "finding");
    assert_eq!(record["confidence"], "verified");
    assert!(record["statement"].as_str().unwrap().chars().count() <= 512);
    assert_eq!(record["evidence"].as_array().unwrap().len(), 1);
    assert!(
        !record["evidence"][0]["source_document_id"]
            .as_str()
            .unwrap()
            .is_empty()
    );
    assert!(
        record["evidence"][0]["excerpt"]
            .as_str()
            .unwrap()
            .chars()
            .count()
            <= 4_000
    );
    drop(calls);
    server.abort();
}

#[tokio::test]
async fn memory_pipeline_consolidates_duplicate_evidence_records() {
    let review_records = json!({
        "status": "ok",
        "workspace_id": "workspace-a",
        "enabled": true,
        "records": [
            {
                "memory_id": "memory-old",
                "session_id": "session-old",
                "kind": "finding",
                "statement": "Use Kogwistar",
                "rationale": "old",
                "confidence": "verified",
                "evidence": [{"kind": "source_span", "source_document_id": "doc-old", "excerpt": "old"}],
                "source_watermark": 1,
                "created_at_ms": 1
            },
            {
                "memory_id": "memory-new",
                "session_id": "session-new",
                "kind": "finding",
                "statement": "use kogwistar",
                "rationale": "new",
                "confidence": "verified",
                "evidence": [{"kind": "source_span", "source_document_id": "doc-new", "excerpt": "new"}],
                "source_watermark": 2,
                "created_at_ms": 2
            }
        ],
        "count": 2
    });
    let handler = MockMemoryHandler {
        review_records: Some(review_records),
        ..MockMemoryHandler::default()
    };
    let calls = handler.calls.clone();
    let (endpoint, server) = spawn_server(handler).await;
    let client = LlmWikiMemoryClient::with_timeout(&endpoint, "secret-test", 1).unwrap();
    let pipeline = KogwistarMemoryPipeline::new(
        common::backend(),
        "workspace-a",
        Arc::new(KeywordEmbedder),
        client,
    );
    let consolidated = pipeline.consolidate_workspace().await.unwrap();
    assert_eq!(consolidated.len(), 1);
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, "memory_review");
        assert_eq!(calls[1].0, "memory_capture");
        let record = &calls[1].1;
        assert!(record.get("memory_id").is_none());
        assert_eq!(record["statement"], "use kogwistar");
        assert_eq!(record["lifecycle_status"], "reviewed");
        assert_eq!(record["source_watermark"], 2);
        assert_eq!(record["evidence"].as_array().unwrap().len(), 2);
        assert_eq!(record["metadata"]["consolidated_count"], 2);
        assert_eq!(record["supersedes_memory_ids"].as_array().unwrap().len(), 2);
    }
    server.abort();

    let exact_records = json!({
        "status": "ok",
        "workspace_id": "workspace-a",
        "enabled": true,
        "records": [
            {
                "memory_id": "memory-old",
                "session_id": "session-old",
                "kind": "finding",
                "statement": "same",
                "confidence": "verified",
                "evidence": [{"kind": "source_span", "source_document_id": "same-doc", "excerpt": "same"}],
                "created_at_ms": 1
            },
            {
                "memory_id": "memory-new",
                "session_id": "session-new",
                "kind": "finding",
                "statement": "same",
                "confidence": "verified",
                "evidence": [{"kind": "source_span", "source_document_id": "same-doc", "excerpt": "same"}],
                "created_at_ms": 2
            }
        ],
        "count": 2
    });
    let handler = MockMemoryHandler {
        review_records: Some(exact_records),
        ..MockMemoryHandler::default()
    };
    let calls = handler.calls.clone();
    let (endpoint, server) = spawn_server(handler).await;
    let client = LlmWikiMemoryClient::with_timeout(&endpoint, "secret-test", 1).unwrap();
    let pipeline = KogwistarMemoryPipeline::new(
        common::backend(),
        "workspace-a",
        Arc::new(KeywordEmbedder),
        client,
    );
    assert!(pipeline.consolidate_workspace().await.unwrap().is_empty());
    assert_eq!(calls.lock().unwrap().len(), 1);
    server.abort();
}

struct DenyCaptureGate;

#[async_trait]
impl MemoryAccessGate for DenyCaptureGate {
    async fn allowed(&self, _workspace_id: &str, operation: &str) -> bool {
        operation != "capture"
    }
}

struct AllowGate;

#[async_trait]
impl MemoryAccessGate for AllowGate {
    async fn allowed(&self, _workspace_id: &str, _operation: &str) -> bool {
        true
    }
}

#[tokio::test]
async fn extraction_lease_and_idempotency_key_guard_duplicate_captures() {
    let backend = common::backend();
    let thread = common::thread_id(732);
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    threads
        .create_thread(common::create_thread_params(thread))
        .await
        .unwrap();
    threads
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::ResponseItem(ResponseItemEnvelope {
                item: ResponseItem::Message {
                    status: None,
                    encrypted_content: None,
                    id: None,
                    role: "user".to_owned(),
                    content: vec![ContentItem::InputText {
                        text: "lease-guarded extraction".to_owned(),
                    }],
                    phase: None,
                    internal_chat_message_metadata_passthrough: None,
                },
                metadata: None,
            })],
        })
        .await
        .unwrap();
    let handler = MockMemoryHandler::default();
    let calls = handler.calls.clone();
    let (endpoint, server) = spawn_server(handler).await;
    let client = LlmWikiMemoryClient::with_timeout(&endpoint, "secret-test", 1).unwrap();
    let pipeline =
        KogwistarMemoryPipeline::new(backend, "workspace-a", Arc::new(KeywordEmbedder), client);
    assert!(
        pipeline
            .acquire_extraction_lease(thread, "worker-a", Duration::from_secs(60))
            .await
            .unwrap()
    );
    assert!(
        !pipeline
            .acquire_extraction_lease(thread, "worker-b", Duration::from_secs(60))
            .await
            .unwrap()
    );
    pipeline
        .release_extraction_lease(thread, "worker-a")
        .await
        .unwrap();
    assert!(
        pipeline
            .acquire_extraction_lease(thread, "worker-b", Duration::from_millis(30))
            .await
            .unwrap()
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        pipeline
            .acquire_extraction_lease(thread, "worker-a", Duration::from_secs(60))
            .await
            .unwrap()
    );
    pipeline
        .release_extraction_lease(thread, "worker-a")
        .await
        .unwrap();

    let first = pipeline
        .extract_thread_idempotent(thread, "extract-key-1")
        .await
        .unwrap();
    let second = pipeline
        .extract_thread_idempotent(thread, "extract-key-1")
        .await
        .unwrap();
    assert_eq!(first, second);
    assert_eq!(first["status"], "captured");
    let third = pipeline
        .extract_thread_idempotent(thread, "extract-key-2")
        .await
        .unwrap();
    assert_eq!(third["status"], "captured");
    assert_eq!(calls.lock().unwrap().len(), 2);
    server.abort();
}

#[tokio::test]
async fn consolidation_singleton_fence_rejects_concurrent_and_stale_owners() {
    let review_records = json!({
        "status": "ok",
        "workspace_id": "workspace-a",
        "enabled": true,
        "records": [
            {
                "memory_id": "memory-old",
                "session_id": "session-old",
                "kind": "finding",
                "statement": "Use Kogwistar",
                "rationale": "old",
                "confidence": "verified",
                "evidence": [{"kind": "source_span", "source_document_id": "doc-old", "excerpt": "old"}],
                "source_watermark": 1,
                "created_at_ms": 1
            },
            {
                "memory_id": "memory-new",
                "session_id": "session-new",
                "kind": "finding",
                "statement": "use kogwistar",
                "rationale": "new",
                "confidence": "verified",
                "evidence": [{"kind": "source_span", "source_document_id": "doc-new", "excerpt": "new"}],
                "source_watermark": 2,
                "created_at_ms": 2
            }
        ],
        "count": 2
    });
    let handler = MockMemoryHandler {
        review_records: Some(review_records),
        ..MockMemoryHandler::default()
    };
    let calls = handler.calls.clone();
    let (endpoint, server) = spawn_server(handler).await;
    let client = LlmWikiMemoryClient::with_timeout(&endpoint, "secret-test", 1).unwrap();
    let pipeline = KogwistarMemoryPipeline::new(
        common::backend(),
        "workspace-a",
        Arc::new(KeywordEmbedder),
        client,
    );
    assert!(
        pipeline
            .acquire_consolidation_fence("worker-1", Duration::from_secs(60))
            .await
            .unwrap()
    );
    assert!(
        !pipeline
            .acquire_consolidation_fence("worker-2", Duration::from_secs(60))
            .await
            .unwrap()
    );
    let held = pipeline
        .consolidate_workspace_fenced("worker-2", Duration::from_secs(60))
        .await;
    assert!(matches!(held, Err(MemoryPipelineError::FenceHeld)));
    assert!(calls.lock().unwrap().is_empty());
    pipeline
        .release_consolidation_fence("worker-1")
        .await
        .unwrap();
    assert!(
        pipeline
            .acquire_consolidation_fence("worker-2", Duration::from_millis(30))
            .await
            .unwrap()
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        pipeline
            .acquire_consolidation_fence("worker-1", Duration::from_secs(60))
            .await
            .unwrap()
    );
    let consolidated = pipeline
        .consolidate_workspace_fenced("worker-1", Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(consolidated.len(), 1);
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0, "memory_review");
    assert_eq!(calls[1].0, "memory_capture");
    drop(calls);
    server.abort();
}

#[tokio::test]
async fn memory_acl_gate_blocks_capture_and_deletion_tombstones_evidence() {
    let backend = common::backend();
    let thread = common::thread_id(731);
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    threads
        .create_thread(common::create_thread_params(thread))
        .await
        .unwrap();
    threads
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::ResponseItem(ResponseItemEnvelope {
                item: ResponseItem::Message {
                    status: None,
                    encrypted_content: None,
                    id: None,
                    role: "user".to_owned(),
                    content: vec![ContentItem::InputText {
                        text: "governed deletion evidence".to_owned(),
                    }],
                    phase: None,
                    internal_chat_message_metadata_passthrough: None,
                },
                metadata: None,
            })],
        })
        .await
        .unwrap();

    // A denied ACL gate must block capture before any wiki transport call.
    let handler = MockMemoryHandler::default();
    let calls = handler.calls.clone();
    let (endpoint, server) = spawn_server(handler).await;
    let client = LlmWikiMemoryClient::with_timeout(&endpoint, "secret-test", 1).unwrap();
    let pipeline = KogwistarMemoryPipeline::new(
        backend.clone(),
        "workspace-a",
        Arc::new(KeywordEmbedder),
        client,
    )
    .with_gate(Arc::new(DenyCaptureGate));
    let error = pipeline.extract_thread(thread).await.unwrap_err();
    assert!(matches!(error, MemoryPipelineError::AccessDenied { .. }));
    assert!(calls.lock().unwrap().is_empty());
    server.abort();

    // Index canonical evidence, then tombstone it and retract derived memories.
    let memory =
        KogwistarHistoryMemory::new(backend.clone(), "workspace-a", Arc::new(KeywordEmbedder));
    memory.index_thread(thread).await.unwrap();
    let evidence = memory.search("", Some(thread), 1, None).await.unwrap();
    let node_id = evidence.evidence.first().unwrap().node_id.clone();

    let review_records = json!({
        "status": "ok",
        "workspace_id": "workspace-a",
        "enabled": true,
        "records": [{
            "memory_id": "memory-derived",
            "session_id": thread.to_string(),
            "kind": "finding",
            "statement": "Use Kogwistar",
            "confidence": "verified",
            "evidence": [{
                "kind": "source_span",
                "source_document_id": node_id,
                "excerpt": "evidence"
            }],
            "created_at_ms": 1
        }],
        "count": 1
    });
    let handler = MockMemoryHandler {
        review_records: Some(review_records),
        ..MockMemoryHandler::default()
    };
    let calls = handler.calls.clone();
    let (endpoint, server) = spawn_server(handler).await;
    let client = LlmWikiMemoryClient::with_timeout(&endpoint, "secret-test", 1).unwrap();
    let pipeline =
        KogwistarMemoryPipeline::new(backend, "workspace-a", Arc::new(KeywordEmbedder), client)
            .with_gate(Arc::new(AllowGate));
    pipeline.extract_thread(thread).await.unwrap();
    assert_eq!(pipeline.tombstone_thread_evidence(thread).await.unwrap(), 1);
    let evidence_after = pipeline
        .memory()
        .search("", Some(thread), 5, None)
        .await
        .unwrap();
    assert!(evidence_after.evidence.is_empty());
    let retracted = pipeline.retract_deleted_evidence_memories().await.unwrap();
    assert_eq!(retracted.len(), 1);
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0].0, "memory_capture");
    assert_eq!(calls[1].0, "memory_review");
    assert_eq!(calls[2].0, "memory_capture");
    assert_eq!(calls[2].1["lifecycle_status"], "tombstoned");
    assert_eq!(calls[2].1["supersedes_memory_ids"][0], "memory-derived");
    assert!(calls[2].1.get("memory_id").is_none());
    drop(calls);
    server.abort();
}
