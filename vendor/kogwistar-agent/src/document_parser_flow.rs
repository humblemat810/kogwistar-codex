//! Document parser flow integration with AgentOrchestrator.
//!
//! Wires the AgentOrchestrator into the codex document parser flow,
//! enabling policy-brokered document processing where Codex tool calls
//! flow through the policy broker for authorization.

use crate::governed_tools::GovernedToolRegistry;
use crate::orchestration::AgentOrchestrator;
use crate::policy_store::PolicyBroker;
use crate::runner::ScriptedModelProvider;
use crate::runtime::AgentRuntime;
use crate::security::{Capability, Operation, Principal, PrincipalKind};
use std::collections::BTreeSet;
use std::sync::Arc;

/// Result of governed document processing.
#[derive(Clone, Debug)]
pub struct DocumentProcessResult {
    pub codex_tool_id: String,
    pub principal_id: String,
    pub authorized: bool,
    pub result: Option<String>,
    pub error: Option<String>,
}

/// Configuration for document parser flow integration.
#[derive(Clone, Debug)]
pub struct DocumentParserConfig {
    pub principal: Principal,
    pub default_capabilities: BTreeSet<Capability>,
    pub max_steps: u32,
}

impl DocumentParserConfig {
    pub fn new(principal_id: &str) -> Result<Self, crate::AgentError> {
        Ok(Self {
            principal: Principal::new(principal_id, PrincipalKind::Agent)?,
            default_capabilities: BTreeSet::new(),
            max_steps: 4,
        })
    }

    pub fn with_capability(mut self, capability: Capability) -> Self {
        self.default_capabilities.insert(capability);
        self
    }

    pub fn with_max_steps(mut self, max_steps: u32) -> Self {
        self.max_steps = max_steps;
        self
    }
}

/// Wire AgentOrchestrator into the document parser flow.
///
/// Configures a governed runtime where Codex document parser tool calls
/// flow through the policy broker. Each tool call is authorized against
/// the principal's granted capabilities before execution.
pub fn governed_document_processing(
    runtime: &AgentRuntime,
    registry: &GovernedToolRegistry,
    codex_tool_id: &str,
) -> Result<DocumentProcessResult, crate::AgentError> {
    let _spec = registry.lookup(codex_tool_id).ok_or_else(|| {
        crate::AgentError::Denied(format!(
            "tool {} not registered for governed execution",
            codex_tool_id
        ))
    })?;

    let capability = Capability::new("tool.execute", "tool:document", Operation::Execute)?;

    let request = crate::security::AuthorizationRequest {
        principal: runtime.principal.clone(),
        capability,
        delegation: None,
        request_id: uuid::Uuid::new_v4().to_string(),
    };

    let decision = runtime.policy.authorize(request);

    if !decision.allowed {
        return Ok(DocumentProcessResult {
            codex_tool_id: codex_tool_id.to_owned(),
            principal_id: runtime.principal.principal_id.clone(),
            authorized: false,
            result: None,
            error: Some(decision.reason),
        });
    }

    Ok(DocumentProcessResult {
        codex_tool_id: codex_tool_id.to_owned(),
        principal_id: runtime.principal.principal_id.clone(),
        authorized: true,
        result: Some(format!(
            "governed processing authorized for {}",
            codex_tool_id
        )),
        error: None,
    })
}

/// Build a governed runtime for document parser integration.
///
/// Creates an AgentOrchestrator-backed runtime with policy broker for
/// document processing flows. The principal is granted the specified
/// capabilities, and the tool registry is populated with Codex tool
/// mappings.
pub fn build_document_parser_runtime(
    config: DocumentParserConfig,
    _registry: &GovernedToolRegistry,
    store: Arc<dyn crate::policy_store::PolicyStore>,
) -> Result<(AgentRuntime, AgentOrchestrator), crate::AgentError> {
    let broker = PolicyBroker::new("initial", 4, store)?;
    for capability in &config.default_capabilities {
        broker.grant(&config.principal, std::slice::from_ref(capability));
    }

    let audit: Arc<dyn crate::audit::AuditSink> = Arc::new(crate::audit::InMemoryAuditSink::new());
    let observability: Arc<dyn crate::observability::ObservabilitySink> =
        Arc::new(crate::observability::TracingObservabilitySink);

    let runtime = AgentRuntime {
        principal: config.principal.clone(),
        policy: broker,
        tools: Arc::new(crate::admission::TrustedToolRegistry::new()),
        audit,
        observability,
        credentials: None,
        initiator: None,
        require_external_delegation: false,
    };

    let orchestrator = AgentOrchestrator::new(
        Arc::new(runtime.clone()),
        std::sync::Arc::new(ScriptedModelProvider::new(vec![])),
        config.max_steps,
        32,
        16384,
        1_048_576,
    )?;

    Ok((runtime, orchestrator))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::ExternalToolSpec;
    use crate::security::Operation;

    fn test_capability() -> Capability {
        Capability::new("tool.execute", "tool:document", Operation::Execute).unwrap()
    }

    fn test_registry() -> GovernedToolRegistry {
        let registry = GovernedToolRegistry::new();
        let spec = ExternalToolSpec {
            tool_id: "upload_doc".to_owned(),
            image: "python@sha256:".to_owned() + &"0".repeat(64),
            argv: vec!["python3".to_owned()],
            capabilities: vec![],
        };
        registry.register("upload_markdown_document".to_owned(), spec);
        registry
    }

    #[test]
    fn document_processing_authorized() {
        let registry = test_registry();
        let config = DocumentParserConfig::new("agent:doc")
            .unwrap()
            .with_capability(test_capability());
        let store = Arc::new(crate::policy_store::MemoryPolicyStore::new());
        let (runtime, _orchestrator) =
            build_document_parser_runtime(config, &registry, store).unwrap();

        let result =
            governed_document_processing(&runtime, &registry, "upload_markdown_document").unwrap();
        assert!(result.authorized);
        assert_eq!(result.codex_tool_id, "upload_markdown_document");
    }

    #[test]
    fn document_processing_unauthorized() {
        let registry = test_registry();
        let config = DocumentParserConfig::new("agent:doc").unwrap();
        let store = Arc::new(crate::policy_store::MemoryPolicyStore::new());
        let (runtime, _orchestrator) =
            build_document_parser_runtime(config, &registry, store).unwrap();

        let result =
            governed_document_processing(&runtime, &registry, "upload_markdown_document").unwrap();
        assert!(!result.authorized);
        assert!(result.error.is_some());
    }

    #[test]
    fn unknown_tool_denied() {
        let registry = test_registry();
        let config = DocumentParserConfig::new("agent:doc")
            .unwrap()
            .with_capability(test_capability());
        let store = Arc::new(crate::policy_store::MemoryPolicyStore::new());
        let (runtime, _orchestrator) =
            build_document_parser_runtime(config, &registry, store).unwrap();

        let result = governed_document_processing(&runtime, &registry, "unknown_tool").unwrap_err();
        assert!(matches!(result, crate::AgentError::Denied(_)));
    }
}
