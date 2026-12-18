use std::sync::{Arc, Mutex};

use kogwistar_codex::LlmWikiMemoryClient;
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
