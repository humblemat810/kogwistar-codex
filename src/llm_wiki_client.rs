use std::time::Duration;

use rmcp::ServiceExt as _;
use rmcp::model::CallToolRequestParams;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClientTransport, StreamableHttpClientTransportConfig,
};
use serde_json::{Map, Value};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum LlmWikiMemoryError {
    #[error("LLM-Wiki transport failed: {0}")]
    Transport(String),
    #[error("LLM-Wiki tool failed: {0}")]
    Tool(String),
    #[error("LLM-Wiki response invalid: {0}")]
    Response(String),
}

pub struct LlmWikiMemoryClient {
    client: reqwest::Client,
    endpoint: String,
    api_key: String,
    timeout: Duration,
}

impl LlmWikiMemoryClient {
    pub fn new(endpoint: &str, api_key: &str) -> Result<Self, LlmWikiMemoryError> {
        Self::with_timeout(endpoint, api_key, 15)
    }

    pub fn with_timeout(
        endpoint: &str,
        api_key: &str,
        timeout_seconds: u64,
    ) -> Result<Self, LlmWikiMemoryError> {
        if endpoint.trim().is_empty() || api_key.is_empty() || timeout_seconds == 0 {
            return Err(LlmWikiMemoryError::Response(
                "endpoint, API key, and a positive timeout are required".to_owned(),
            ));
        }
        let timeout = Duration::from_secs(timeout_seconds);
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .map_err(|error| LlmWikiMemoryError::Transport(error.to_string()))?;
        Ok(Self {
            client,
            endpoint: endpoint.to_owned(),
            api_key: api_key.to_owned(),
            timeout,
        })
    }

    pub async fn recall(
        &self,
        workspace_id: &str,
        query_text: &str,
        limit: usize,
        stream_ids: &[String],
    ) -> Result<Value, LlmWikiMemoryError> {
        let arguments = serde_json::from_value(serde_json::json!({
            "workspace_id": workspace_id,
            "query_text": query_text,
            "include_inferred": true,
            "limit": limit,
            "stream_ids": stream_ids,
        }))
        .map_err(|error| LlmWikiMemoryError::Response(error.to_string()))?;
        self.call("memory_recall", arguments).await
    }

    pub async fn capture(&self, record: Value) -> Result<Value, LlmWikiMemoryError> {
        let Value::Object(arguments) = record else {
            return Err(LlmWikiMemoryError::Response(
                "memory capture requires a record object".to_owned(),
            ));
        };
        self.call("memory_capture", arguments).await
    }

    pub async fn review(
        &self,
        workspace_id: &str,
        kind: Option<&str>,
        confidence: Option<&str>,
        lifecycle_status: Option<&str>,
        limit: usize,
        stream_ids: &[String],
    ) -> Result<Value, LlmWikiMemoryError> {
        let mut arguments = Map::new();
        arguments.insert(
            "workspace_id".to_owned(),
            Value::String(workspace_id.to_owned()),
        );
        if let Some(kind) = kind {
            arguments.insert("kind".to_owned(), Value::String(kind.to_owned()));
        }
        if let Some(confidence) = confidence {
            arguments.insert(
                "confidence".to_owned(),
                Value::String(confidence.to_owned()),
            );
        }
        if let Some(lifecycle_status) = lifecycle_status {
            arguments.insert(
                "lifecycle_status".to_owned(),
                Value::String(lifecycle_status.to_owned()),
            );
        }
        arguments.insert("limit".to_owned(), Value::from(limit));
        arguments.insert(
            "stream_ids".to_owned(),
            serde_json::to_value(stream_ids)
                .map_err(|error| LlmWikiMemoryError::Response(error.to_string()))?,
        );
        self.call("memory_review", arguments).await
    }

    async fn call(
        &self,
        name: &str,
        arguments: Map<String, Value>,
    ) -> Result<Value, LlmWikiMemoryError> {
        let mut config = StreamableHttpClientTransportConfig::with_uri(self.endpoint.clone());
        config.auth_header = Some(self.api_key.clone());
        config.control_request_timeout = self.timeout;
        let transport = StreamableHttpClientTransport::with_client(self.client.clone(), config);
        let client = ()
            .serve(transport)
            .await
            .map_err(|error| LlmWikiMemoryError::Transport(error.to_string()))?;
        let result = client
            .call_tool(CallToolRequestParams::new(name.to_owned()).with_arguments(arguments))
            .await;
        let _ = client.cancel().await;
        let result = result.map_err(|error| LlmWikiMemoryError::Tool(error.to_string()))?;
        if result.is_error == Some(true) {
            return Err(LlmWikiMemoryError::Tool(content_text(&result)));
        }
        if let Some(structured) = result.structured_content {
            return Ok(structured);
        }
        let text = content_text(&result);
        serde_json::from_str(&text).map_err(|error| LlmWikiMemoryError::Response(error.to_string()))
    }
}

fn content_text(result: &rmcp::model::CallToolResult) -> String {
    result
        .content
        .iter()
        .filter_map(|content| content.as_text().map(|text| text.text.clone()))
        .collect::<Vec<_>>()
        .join("\n")
}
