//! CODEX-08 frozen contract batch: the auth-bound memory completion client
//! binds the vendor `ModelProvider` streaming path. A local SSE server stands
//! in for the model backend so vendor stream decoding, the output-item
//! fallback, and HTTP/transport error mapping run without network access.

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;
use axum::routing::post;
use codex_http_client::{HttpClientFactory, OutboundProxyPolicy};
use codex_model_provider::WorkspaceRoutingContext;
use codex_model_provider::create_model_provider;
use codex_model_provider_info::{WireApi, create_oss_provider_with_base_url};
use codex_protocol::protocol::SessionSource;
use kogwistar_codex::{MemoryCompletionClient, MemoryCompletionRequest, ModelModelProviderClient};
use serde_json::{Value, json};

const TEST_MODEL: &str = "gpt-5-codex";
const TEST_ORIGINATOR: &str = "test_originator";
const TEST_INSTALLATION_ID: &str = "11111111-1111-4111-8111-111111111111";

/// Recorded request bodies from the local server, for wiring assertions.
#[derive(Clone, Default)]
struct RecordedRequests(Arc<Mutex<Vec<Value>>>);

#[derive(Clone)]
struct ServerSpec {
    status: StatusCode,
    body: String,
    requests: RecordedRequests,
}

async fn handle_request(State(spec): State<ServerSpec>, body: String) -> impl IntoResponse {
    if let Ok(value) = serde_json::from_str::<Value>(&body) {
        spec.requests.0.lock().unwrap().push(value);
    }
    let content_type = if spec.status.is_success() {
        "text/event-stream"
    } else {
        "application/json"
    };
    (
        spec.status,
        [(CONTENT_TYPE, content_type)],
        spec.body.clone(),
    )
}

async fn spawn_server(
    status: StatusCode,
    body: String,
) -> (String, RecordedRequests, tokio::task::JoinHandle<()>) {
    let requests = RecordedRequests::default();
    let spec = ServerSpec {
        status,
        body,
        requests: requests.clone(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let app = Router::new()
            .route("/v1/responses", post(handle_request))
            .with_state(spec);
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{address}"), requests, server)
}

fn build_client(base_url: &str) -> ModelModelProviderClient {
    let provider_info =
        create_oss_provider_with_base_url(&format!("{base_url}/v1"), WireApi::Responses);
    ModelModelProviderClient::new(
        create_model_provider(provider_info, /*auth_manager*/ None),
        /*auth_manager*/ None,
        TEST_INSTALLATION_ID.to_owned(),
        TEST_ORIGINATOR.to_owned(),
        SessionSource::Cli,
        HttpClientFactory::new(OutboundProxyPolicy::ReqwestDefault),
        WorkspaceRoutingContext::new("https://chatgpt.com/backend-api".into()),
    )
}

fn request(system_prompt: &str, input_text: &str) -> MemoryCompletionRequest {
    MemoryCompletionRequest {
        model: TEST_MODEL.to_owned(),
        system_prompt: system_prompt.to_owned(),
        input_text: input_text.to_owned(),
    }
}

fn sse_body(events: Vec<Value>) -> String {
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect()
}

#[tokio::test]
async fn provider_client_streams_completion_via_local_server() {
    let body = sse_body(vec![
        json!({"type": "response.output_text.delta", "delta": "hello "}),
        json!({"type": "response.output_text.delta", "delta": "world"}),
        json!({
            "type": "response.completed",
            "response": {
                "id": "resp_1",
                "usage": {"input_tokens": 1, "output_tokens": 2, "total_tokens": 3}
            }
        }),
    ]);
    let (base_url, requests, server) = spawn_server(StatusCode::OK, body).await;
    let client = build_client(&base_url);

    let result = client
        .complete(&request("summarize the rollout", "rollout text"))
        .await;

    server.abort();
    assert_eq!(result.unwrap(), "hello world");
    let recorded = requests.0.lock().unwrap();
    assert_eq!(recorded.len(), 1, "exactly one request reaches the backend");
    let body_text = recorded[0].to_string();
    assert!(
        body_text.contains(TEST_MODEL),
        "request should carry the model slug"
    );
    assert!(
        body_text.contains("rollout text"),
        "request should carry the consumer input text"
    );
    assert!(
        body_text.contains("summarize the rollout"),
        "request should carry the system prompt"
    );
}

#[tokio::test]
async fn provider_client_maps_output_item_fallback() {
    let body = sse_body(vec![
        json!({
            "type": "response.output_item.done",
            "item": {
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "fallback text"}]
            }
        }),
        json!({"type": "response.completed", "response": {"id": "resp_2"}}),
    ]);
    let (base_url, _requests, server) = spawn_server(StatusCode::OK, body).await;
    let client = build_client(&base_url);

    let result = client.complete(&request("sys", "input")).await;

    server.abort();
    assert_eq!(
        result.unwrap(),
        "fallback text",
        "a delta-less completion must fall back to the finished output item"
    );
}

#[tokio::test]
async fn provider_client_maps_http_and_transport_errors() {
    let (base_url, _requests, server) = spawn_server(
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":{"message":"backend failed"}}"#.to_owned(),
    )
    .await;
    let client = build_client(&base_url);

    let result = client.complete(&request("sys", "input")).await;

    server.abort();
    assert!(
        result.is_err(),
        "an HTTP 500 backend must surface as a completion error"
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let client = build_client(&format!("http://{address}"));

    let result = client.complete(&request("sys", "input")).await;

    assert!(
        result.is_err(),
        "a refused connection must surface as a completion error"
    );
}
