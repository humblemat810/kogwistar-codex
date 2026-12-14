use std::borrow::Cow;
use std::sync::Arc;

use codex_protocol::ThreadId;
use kogwistar_store::GraphMutationStore;
use rmcp::ErrorData as McpError;
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ContentBlock, JsonObject, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
};
use serde::Deserialize;
use serde_json::json;

use crate::history_memory::{HistoryEmbedder, KogwistarHistoryMemory};

#[derive(Clone)]
pub struct KogwistarHistoryMcpServer<S, E> {
    memory: Arc<KogwistarHistoryMemory<S, E>>,
    tools: Arc<Vec<Tool>>,
}

impl<S, E> KogwistarHistoryMcpServer<S, E> {
    pub fn new(memory: Arc<KogwistarHistoryMemory<S, E>>) -> Self {
        let schema: JsonObject = serde_json::from_value(json!({
            "type": "object",
            "properties": {
                "query": { "type": "string" },
                "thread_id": { "type": "string", "format": "uuid" },
                "limit": { "type": "integer", "minimum": 1, "maximum": 50 },
                "minimum_score": { "type": "number", "minimum": 0, "maximum": 1 }
            },
            "required": ["query"],
            "additionalProperties": false
        }))
        .unwrap_or_else(|_| unreachable!("static history tool schema is valid"));
        let tool = Tool::new(
            Cow::Borrowed("search_codex_history"),
            Cow::Borrowed(
                "Search canonical Codex thread history with Kogwistar vector retrieval and related graph edges.",
            ),
            Arc::new(schema),
        );
        Self {
            memory,
            tools: Arc::new(vec![tool]),
        }
    }
}

#[derive(Deserialize)]
struct SearchArgs {
    query: String,
    thread_id: Option<String>,
    limit: Option<usize>,
    minimum_score: Option<f64>,
}

impl<S: GraphMutationStore + 'static, E: HistoryEmbedder + 'static> ServerHandler
    for KogwistarHistoryMcpServer<S, E>
{
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: rmcp::service::RequestContext<rmcp::service::RoleServer>,
    ) -> impl Future<Output = Result<ListToolsResult, McpError>> + Send + '_ {
        let tools = self.tools.clone();
        async move { Ok(ListToolsResult::with_all_items((*tools).clone())) }
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: rmcp::service::RequestContext<rmcp::service::RoleServer>,
    ) -> Result<rmcp::model::CallToolResponse, McpError> {
        if request.name.as_ref() != "search_codex_history" {
            return Err(McpError::invalid_params(
                format!("unknown tool: {}", request.name),
                None,
            ));
        }
        let args: SearchArgs = request
            .arguments
            .map(|arguments| {
                serde_json::from_value(serde_json::Value::Object(arguments.into_iter().collect()))
            })
            .transpose()
            .map_err(|error| McpError::invalid_params(error.to_string(), None))?
            .ok_or_else(|| McpError::invalid_params("missing tool arguments", None))?;
        let thread_id = args
            .thread_id
            .as_deref()
            .map(ThreadId::from_string)
            .transpose()
            .map_err(|error| McpError::invalid_params(error.to_string(), None))?;
        let result = self
            .memory
            .search(
                &args.query,
                thread_id,
                args.limit.unwrap_or(5).clamp(1, 50),
                args.minimum_score,
            )
            .await
            .map_err(|error| McpError::internal_error(error.to_string(), None))?;
        let structured = serde_json::to_value(&result)
            .map_err(|error| McpError::internal_error(error.to_string(), None))?;
        let text = serde_json::to_string_pretty(&structured)
            .map_err(|error| McpError::internal_error(error.to_string(), None))?;
        let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
        result.structured_content = Some(structured);
        Ok(result.into())
    }
}
