//! MCP process-boundary contracts without importing an MCP SDK.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::credentials::ScopedCredential;
use crate::execution::{ExternalExecutionRequest, ExternalExecutionResult, ExternalExecutor};
use crate::runtime::AgentRuntime;
use crate::security::{Delegation, Principal};
use crate::AgentError;

const MAX_INVOCATION_BYTES: usize = 1_048_576;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct McpServerDescriptor {
    pub server_id: String,
    pub principal: Principal,
    pub image: String,
    pub command: Vec<String>,
}

impl McpServerDescriptor {
    pub fn new(server_id: &str, image: &str, command: Vec<String>) -> Result<Self, AgentError> {
        let server_id = crate::security::required(server_id, "server_id")?;
        let principal = Principal::new(
            &format!("tool:{server_id}"),
            crate::security::PrincipalKind::Tool,
        )?;
        if !crate::security::is_pinned_image(image) {
            return Err(AgentError::InvalidRequest(
                "MCP server images must use a SHA-256 digest".to_owned(),
            ));
        }
        if command.is_empty()
            || command
                .iter()
                .any(|item| item.is_empty() || item.contains('\0'))
        {
            return Err(AgentError::InvalidRequest(
                "MCP server command is required and must be NUL-free".to_owned(),
            ));
        }
        Ok(Self {
            server_id,
            principal,
            image: image.to_owned(),
            command,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct McpInvocation {
    pub tool_name: String,
    pub arguments: serde_json::Value,
    pub request_id: String,
}

impl McpInvocation {
    pub fn new(
        tool_name: &str,
        arguments: serde_json::Value,
        request_id: Option<String>,
    ) -> Result<Self, AgentError> {
        let tool_name = crate::security::required(tool_name, "tool_name")?;
        if tool_name != tool_name.trim() || tool_name.contains('\0') {
            return Err(AgentError::InvalidRequest(
                "MCP tool_name must be canonical and NUL-free".to_owned(),
            ));
        }
        let request_id = match request_id {
            Some(value) if !value.is_empty() => crate::security::required(&value, "request_id")?,
            _ => uuid::Uuid::new_v4().simple().to_string(),
        };
        Ok(Self {
            tool_name,
            arguments,
            request_id,
        })
    }

    pub fn payload(&self) -> Result<Vec<u8>, AgentError> {
        let envelope = serde_json::json!({
            "jsonrpc": "2.0",
            "id": self.request_id,
            "method": "tools/call",
            "params": {
                "name": self.tool_name,
                "arguments": self.arguments,
            }
        });
        let payload = serde_json::to_vec(&envelope)?;
        if payload.len() > MAX_INVOCATION_BYTES {
            return Err(AgentError::InvalidRequest(
                "MCP invocation payload exceeds the configured input limit".to_owned(),
            ));
        }
        Ok(payload)
    }
}

pub struct McpGateway;

impl McpGateway {
    pub fn invoke(
        runtime: &AgentRuntime,
        server: &McpServerDescriptor,
        invocation: &McpInvocation,
        executor: &dyn ExternalExecutor,
        delegation: &Delegation,
        credential: &ScopedCredential,
    ) -> Result<crate::runtime::ExecutionResult, AgentError> {
        if delegation.delegate != server.principal || credential.principal != server.principal {
            return Err(AgentError::Denied(
                "MCP credential must be delegated to the server principal".to_owned(),
            ));
        }
        let request = ExternalExecutionRequest::new(
            &server.server_id,
            &server.image,
            server.command.clone(),
            BTreeMap::new(),
            Some(invocation.payload()?),
            Some(invocation.request_id.clone()),
        )?;
        runtime.call_external(
            request,
            executor,
            "mcp.invoke",
            &format!("mcp:{}", server.server_id),
            Some(delegation),
            Some(credential),
            Some("KOGWISTAR_SCOPED_TOKEN"),
        )
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

pub trait HttpTransport: Send + Sync {
    fn request(
        &self,
        endpoint: &str,
        body: &[u8],
        bearer_token: &str,
        timeout_seconds: f64,
        max_response_bytes: usize,
    ) -> Result<HttpResponse, AgentError>;
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct StreamableHttpMcpServerDescriptor {
    pub server_id: String,
    pub principal: Principal,
    pub endpoint: String,
    pub allowed_hosts: std::collections::BTreeSet<String>,
    pub timeout_seconds: f64,
    pub max_response_bytes: usize,
}

impl StreamableHttpMcpServerDescriptor {
    pub fn new(
        server_id: &str,
        endpoint: &str,
        allowed_hosts: std::collections::BTreeSet<String>,
        timeout_seconds: f64,
        max_response_bytes: usize,
    ) -> Result<Self, AgentError> {
        let server_id = crate::security::required(server_id, "server_id")?;
        let principal = Principal::new(
            &format!("tool:{server_id}"),
            crate::security::PrincipalKind::Tool,
        )?;
        for host in &allowed_hosts {
            if host.is_empty() || host.trim() != host.as_str() || host.contains("://") {
                return Err(AgentError::InvalidRequest(
                    "allowed_hosts must contain exact host names".to_owned(),
                ));
            }
        }
        if allowed_hosts.is_empty() {
            return Err(AgentError::InvalidRequest(
                "allowed_hosts must contain exact host names".to_owned(),
            ));
        }
        if timeout_seconds <= 0.0 || max_response_bytes == 0 {
            return Err(AgentError::InvalidRequest(
                "HTTP MCP limits must be positive and finite".to_owned(),
            ));
        }
        if !timeout_seconds.is_finite() {
            return Err(AgentError::InvalidRequest(
                "HTTP MCP limits must be positive and finite".to_owned(),
            ));
        }
        if timeout_seconds <= 0.0 {
            return Err(AgentError::InvalidRequest(
                "HTTP MCP timeout must be positive".to_owned(),
            ));
        }
        let descriptor = Self {
            server_id,
            principal,
            endpoint: endpoint.to_owned(),
            allowed_hosts,
            timeout_seconds,
            max_response_bytes,
        };
        descriptor.validate_endpoint()?;
        Ok(descriptor)
    }

    pub fn validate_endpoint(&self) -> Result<(), AgentError> {
        let Some(rest) = self.endpoint.strip_prefix("https://") else {
            return Err(AgentError::InvalidRequest(
                "MCP endpoint must be an HTTPS URL without credentials, query, or fragment"
                    .to_owned(),
            ));
        };
        if self.endpoint.contains('?') || self.endpoint.contains('#') {
            return Err(AgentError::InvalidRequest(
                "MCP endpoint must be an HTTPS URL without credentials, query, or fragment"
                    .to_owned(),
            ));
        }
        let authority_end = rest.find('/').unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if authority.contains('@') {
            return Err(AgentError::InvalidRequest(
                "MCP endpoint must be an HTTPS URL without credentials, query, or fragment"
                    .to_owned(),
            ));
        }
        let host = if let Some(host) = authority.strip_prefix('[') {
            let Some((host, remainder)) = host.split_once(']') else {
                return Err(AgentError::InvalidRequest(
                    "MCP endpoint must be an HTTPS URL without credentials, query, or fragment"
                        .to_owned(),
                ));
            };
            if !remainder.is_empty() && !remainder.starts_with(':') {
                return Err(AgentError::InvalidRequest(
                    "MCP endpoint must be an HTTPS URL without credentials, query, or fragment"
                        .to_owned(),
                ));
            }
            host
        } else {
            authority.split(':').next().unwrap_or_default()
        };
        if host.is_empty() || host.trim() != host || !self.allowed_hosts.contains(host) {
            return Err(AgentError::InvalidRequest(
                if host.is_empty() || host.trim() != host {
                    "MCP endpoint must be an HTTPS URL without credentials, query, or fragment"
                } else {
                    "MCP endpoint host is not allow-listed"
                }
                .to_owned(),
            ));
        }
        Ok(())
    }
}

pub struct StreamableHttpMcpGateway {
    pub transport: Arc<dyn HttpTransport>,
}

impl StreamableHttpMcpGateway {
    pub fn new(transport: Arc<dyn HttpTransport>) -> Self {
        Self { transport }
    }

    pub fn invoke(
        &self,
        runtime: &AgentRuntime,
        server: &StreamableHttpMcpServerDescriptor,
        invocation: &McpInvocation,
        delegation: &Delegation,
        credential: &ScopedCredential,
    ) -> Result<crate::runtime::ExecutionResult, AgentError> {
        if delegation.delegate != server.principal || credential.principal != server.principal {
            return Err(AgentError::Denied(
                "MCP credential must be delegated to the server principal".to_owned(),
            ));
        }
        let endpoint_digest = format!("{:x}", Sha256::digest(server.endpoint.as_bytes()));
        let request = ExternalExecutionRequest::new(
            &server.server_id,
            &format!("mcp-http@sha256:{endpoint_digest}"),
            Vec::new(),
            BTreeMap::new(),
            Some(invocation.payload()?),
            Some(invocation.request_id.clone()),
        )?;
        let executor = HttpMcpExecutor {
            server: server.clone(),
            transport: self.transport.clone(),
        };
        runtime.call_external(
            request,
            &executor,
            "mcp.invoke",
            &format!("mcp:{}", server.server_id),
            Some(delegation),
            Some(credential),
            Some("KOGWISTAR_SCOPED_TOKEN"),
        )
    }
}

struct HttpMcpExecutor {
    server: StreamableHttpMcpServerDescriptor,
    transport: Arc<dyn HttpTransport>,
}

impl ExternalExecutor for HttpMcpExecutor {
    fn run(
        &self,
        request: ExternalExecutionRequest,
    ) -> Result<ExternalExecutionResult, AgentError> {
        let Some(stdin) = request.stdin else {
            return Err(AgentError::Denied(
                "HTTP MCP executor requires one scoped token and request body".to_owned(),
            ));
        };
        let token = request
            .environment
            .get("KOGWISTAR_SCOPED_TOKEN")
            .ok_or_else(|| {
                AgentError::Denied("HTTP MCP executor requires one scoped token".to_owned())
            })?;
        let response = self.transport.request(
            &self.server.endpoint,
            &stdin,
            token,
            self.server.timeout_seconds,
            self.server.max_response_bytes,
        )?;
        if !matches!(response.status, 200..=299) {
            return Err(AgentError::Transport(format!(
                "MCP HTTP request failed with status {}",
                response.status
            )));
        }
        Ok(ExternalExecutionResult {
            returncode: Some(0),
            stdout: response.body,
            stderr: Vec::new(),
            timed_out: false,
            cancelled: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn http_descriptor_requires_exact_allowlisted_https_endpoint() {
        let allowed_hosts = BTreeSet::from(["mcp.example".to_owned()]);
        let server = StreamableHttpMcpServerDescriptor::new(
            "server",
            "https://mcp.example/mcp",
            allowed_hosts,
            30.0,
            1_048_576,
        )
        .unwrap();
        assert!(server.validate_endpoint().is_ok());

        let hosts = BTreeSet::from(["mcp.example".to_owned()]);
        for endpoint in [
            "http://mcp.example/mcp",
            "https://user@mcp.example/mcp",
            "https://mcp.example/mcp?query=1",
            "https://mcp.example/mcp#fragment",
            "https://other.example/mcp",
        ] {
            let error = StreamableHttpMcpServerDescriptor::new(
                "server",
                endpoint,
                hosts.clone(),
                30.0,
                1_048_576,
            )
            .unwrap_err();
            assert!(matches!(error, AgentError::InvalidRequest(_)));
        }
    }

    #[test]
    fn stdio_descriptor_requires_lowercase_pinned_digest() {
        let error = McpServerDescriptor::new(
            "server",
            "registry.example/mcp@sha256:"
                .to_owned()
                .to_uppercase()
                .as_str(),
            vec!["run".to_owned()],
        );
        assert!(error.is_err());
    }
}
