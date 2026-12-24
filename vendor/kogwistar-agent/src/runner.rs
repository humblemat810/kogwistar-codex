//! Pure Rust end-to-end runner for the secure agent.
//!
//! This module assembles a governed run without Python: it builds the policy
//! broker, runtime, orchestrator, and provider, dispatches external actions
//! through an injected executor, and records every receipt.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::admission::TrustedToolRegistry;
#[cfg(feature = "sqlite")]
use crate::audit::SQLiteAuditSink;
use crate::audit::{AuditSink, InMemoryAuditSink};
use crate::execution::{ExternalExecutionRequest, ExternalExecutor};
use crate::orchestration::ActionIntent;
use crate::orchestration::AgentOrchestrator;
use crate::orchestration::AgentRunResult;
use crate::orchestration::ExternalActionDispatcher;
use crate::orchestration::ModelMessage;
use crate::orchestration::ModelProvider;
use crate::orchestration::ModelRequest;
use crate::orchestration::ModelResponse;
use crate::policy_store::MemoryPolicyStore;
use crate::policy_store::PolicyBroker;
use crate::policy_store::PolicyStore;
#[cfg(feature = "sqlite")]
use crate::policy_store::SQLitePolicyStore;
use crate::runtime::AgentRuntime;
use crate::runtime::ExecutionResult;
use crate::security::Capability;
use crate::security::Principal;

pub const DEFAULT_MAX_STEPS: u32 = 4;
pub const DEFAULT_MAX_MESSAGES: usize = 32;
pub const DEFAULT_MAX_TOOL_RESULT_BYTES: usize = 16_384;
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 1_048_576;

/// One external tool this run is allowed to dispatch.
///
/// The declared image and argument vector are authoritative. A model proposal
/// never selects the image or the arguments; it can only name a declared tool.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ExternalToolSpec {
    pub tool_id: String,
    pub image: String,
    #[serde(default)]
    pub argv: Vec<String>,
    #[serde(default)]
    pub capabilities: Vec<Capability>,
}

/// The model provider for a run.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProviderSpec {
    /// Responses are supplied with the request; no external trust boundary is crossed.
    Scripted { responses: Vec<ModelResponse> },
    /// The model runs inside a digest-pinned container through the executor.
    Docker {
        image: String,
        #[serde(default)]
        argv: Vec<String>,
    },
}

/// A complete run request.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RunRequest {
    pub principal: Principal,
    #[serde(default)]
    pub grants: Vec<Capability>,
    pub messages: Vec<ModelMessage>,
    pub provider: ProviderSpec,
    #[serde(default)]
    pub tools: Vec<ExternalToolSpec>,
    #[serde(default)]
    pub max_steps: Option<u32>,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub policy_store_path: Option<String>,
    #[serde(default)]
    pub audit_path: Option<String>,
}

/// A provider that replays responses supplied with the request.
pub struct ScriptedModelProvider {
    responses: Mutex<VecDeque<ModelResponse>>,
}

impl ScriptedModelProvider {
    pub fn new(responses: Vec<ModelResponse>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
        }
    }
}

impl ModelProvider for ScriptedModelProvider {
    fn complete(&self, _request: ModelRequest) -> Result<ModelResponse, crate::AgentError> {
        self.responses.lock().unwrap().pop_front().ok_or_else(|| {
            crate::AgentError::InvalidRequest(
                "scripted provider has no remaining response".to_owned(),
            )
        })
    }
}

/// A provider that runs the model inside a digest-pinned container.
pub struct DockerModelProvider {
    executor: Arc<dyn ExternalExecutor>,
    image: String,
    argv: Vec<String>,
}

impl DockerModelProvider {
    pub fn new(executor: Arc<dyn ExternalExecutor>, image: String, argv: Vec<String>) -> Self {
        Self {
            executor,
            image,
            argv,
        }
    }
}

impl ModelProvider for DockerModelProvider {
    fn complete(&self, request: ModelRequest) -> Result<ModelResponse, crate::AgentError> {
        let payload = serde_json::to_vec(&request)?;
        let execution = ExternalExecutionRequest::new(
            "model",
            &self.image,
            self.argv.clone(),
            BTreeMap::new(),
            Some(payload),
            None,
        )?;
        let result = self.executor.run(execution)?;
        if result.cancelled {
            return Err(crate::AgentError::Transport(
                "model execution was cancelled".to_owned(),
            ));
        }
        if result.returncode != Some(0) {
            return Err(crate::AgentError::Transport(format!(
                "model execution failed with exit code {}",
                result
                    .returncode
                    .map(|code| code.to_string())
                    .unwrap_or_default()
            )));
        }
        Ok(serde_json::from_slice(&result.stdout)?)
    }
}

/// Dispatches model proposals to declared external tools only.
///
/// The declared tool list is the run-scoped admission boundary: a proposal
/// for an undeclared tool is refused before any executor is reached, and the
/// declared image and arguments replace whatever the model proposed.
struct GovernedExternalDispatcher<'a> {
    runtime: &'a AgentRuntime,
    executor: &'a dyn ExternalExecutor,
    tools: &'a [ExternalToolSpec],
}

impl ExternalActionDispatcher for GovernedExternalDispatcher<'_> {
    fn dispatch(&self, intent: ActionIntent) -> Result<ExecutionResult, crate::AgentError> {
        let proposal = &intent.proposal;
        let Some(spec) = self
            .tools
            .iter()
            .find(|tool| tool.tool_id == proposal.tool_id)
        else {
            let reason = format!("tool is not declared for this run: {}", proposal.tool_id);
            return self.runtime.deny_external(
                &proposal.tool_id,
                &proposal.resource,
                &reason,
                intent.run_id.as_deref(),
            );
        };
        let request = ExternalExecutionRequest::new(
            &spec.tool_id,
            &spec.image,
            spec.argv.clone(),
            BTreeMap::new(),
            None,
            None,
        )?;
        self.runtime.call_external_with_control(
            request,
            self.executor,
            &proposal.capability_name,
            &proposal.resource,
            None,
            None,
            None,
            None,
            intent.run_id.as_deref(),
        )
    }
}

/// Build the governed runtime for a run request.
pub fn build_runtime(request: &RunRequest) -> Result<AgentRuntime, crate::AgentError> {
    let store: Arc<dyn PolicyStore> = match &request.policy_store_path {
        #[cfg(feature = "sqlite")]
        Some(path) => Arc::new(SQLitePolicyStore::new(path)?),
        #[cfg(not(feature = "sqlite"))]
        Some(_) => {
            return Err(crate::AgentError::InvalidRequest(
                "policy store path requires the sqlite feature".to_owned(),
            ))
        }
        None => Arc::new(MemoryPolicyStore::new()),
    };
    let broker = PolicyBroker::new("initial", 4, store)?;
    for capability in &request.grants {
        broker.grant(&request.principal, std::slice::from_ref(capability));
    }
    let audit: Arc<dyn AuditSink> = match &request.audit_path {
        #[cfg(feature = "sqlite")]
        Some(path) => Arc::new(SQLiteAuditSink::new(path)?),
        #[cfg(not(feature = "sqlite"))]
        Some(_) => {
            return Err(crate::AgentError::InvalidRequest(
                "audit path requires the sqlite feature".to_owned(),
            ))
        }
        None => Arc::new(InMemoryAuditSink::new()),
    };
    let observability: Arc<dyn crate::observability::ObservabilitySink> =
        Arc::new(crate::observability::TracingObservabilitySink);
    Ok(AgentRuntime {
        principal: request.principal.clone(),
        policy: broker,
        tools: Arc::new(TrustedToolRegistry::new()),
        audit,
        observability,
        credentials: None,
        initiator: None,
        require_external_delegation: false,
    })
}

/// Build the model provider for a run request.
pub fn build_provider(
    request: &RunRequest,
    executor: Arc<dyn ExternalExecutor>,
) -> Result<Arc<dyn ModelProvider>, crate::AgentError> {
    match &request.provider {
        ProviderSpec::Scripted { responses } => {
            Ok(Arc::new(ScriptedModelProvider::new(responses.clone())))
        }
        ProviderSpec::Docker { image, argv } => Ok(Arc::new(DockerModelProvider::new(
            executor,
            image.clone(),
            argv.clone(),
        ))),
    }
}

/// Run one complete governed request without Python.
pub fn run_agent(
    request: &RunRequest,
    executor: Arc<dyn ExternalExecutor>,
) -> Result<AgentRunResult, crate::AgentError> {
    let provider = build_provider(request, executor.clone())?;
    run_agent_with_provider(request, executor, provider)
}

/// Run one complete governed request with an injected provider.
///
/// This is the interoperability entry point. The provider may be a native
/// Rust provider or a `seam::ModelProvider` adapted into the typed
/// orchestrator contract, so a plugin in another language can drive the same
/// governed runtime.
pub fn run_agent_with_provider(
    request: &RunRequest,
    executor: Arc<dyn ExternalExecutor>,
    provider: Arc<dyn ModelProvider>,
) -> Result<AgentRunResult, crate::AgentError> {
    let runtime = Arc::new(build_runtime(request)?);
    let orchestrator = AgentOrchestrator::new(
        runtime.clone(),
        provider,
        request.max_steps.unwrap_or(DEFAULT_MAX_STEPS),
        DEFAULT_MAX_MESSAGES,
        DEFAULT_MAX_TOOL_RESULT_BYTES,
        DEFAULT_MAX_RESPONSE_BYTES,
    )?;
    let tools = request
        .tools
        .iter()
        .map(serde_json::to_value)
        .collect::<Result<Vec<serde_json::Value>, serde_json::Error>>()?;
    let dispatcher = GovernedExternalDispatcher {
        runtime: runtime.as_ref(),
        executor: executor.as_ref(),
        tools: &request.tools,
    };
    orchestrator.run_with_control(
        request.messages.clone(),
        tools,
        Some(&dispatcher),
        request.run_id.as_deref(),
        None,
    )
}
