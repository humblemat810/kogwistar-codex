//! Secure agent runtime boundary implemented in Rust.
//!
//! Python remains the reference implementation and default dispatch target.
//! Plugin seams are explicitly injected; runtime plugin discovery is forbidden.

pub mod admission;
pub mod audit;
pub mod cancellation;
#[cfg(feature = "sqlite")]
pub mod cli;
pub mod control;
pub mod core_adapter;
pub mod credentials;
pub mod document_parser_flow;
pub mod execution;
pub mod governed_tools;
pub mod graph_policy_store;
pub mod mcp_boundary;
pub mod observability;
pub mod orchestration;
pub mod policy_store;
pub mod review;
pub mod runner;
pub mod runtime;
pub mod seam;
pub mod security;
pub mod storage;
pub mod turns;

#[derive(Debug, thiserror::Error)]
pub enum AgentError {
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("authorization denied: {0}")]
    Denied(String),
    #[error("transport error: {0}")]
    Transport(String),
}

#[cfg(feature = "sqlite")]
impl From<rusqlite::Error> for AgentError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Transport(error.to_string())
    }
}

impl From<std::io::Error> for AgentError {
    fn from(error: std::io::Error) -> Self {
        Self::Transport(error.to_string())
    }
}

impl From<serde_json::Error> for AgentError {
    fn from(error: serde_json::Error) -> Self {
        Self::InvalidRequest(error.to_string())
    }
}

pub use admission::{
    ArtifactAdmission, ArtifactKind, ArtifactManifest, ImageAdmission, ReleaseVerifier,
    SignedImageRelease, SignedToolRelease, ToolCallable, ToolDescriptor, ToolTrust,
    TrustedToolRegistry,
};
#[cfg(feature = "sqlite")]
pub use audit::SQLiteAuditSink;
pub use audit::{
    AuditOutboxBatch, AuditOutboxCursor, AuditOutboxItem, AuditSink, InMemoryAuditSink,
    JsonlAuditSink,
};
pub use cancellation::CancellationToken;
pub use control::{
    ControlItem, ControlPolicy, ControlQueue, MemoryControlQueue, SharedControlQueue,
    StoreControlQueue,
};
pub use core_adapter::CoreAgentProfile;
#[cfg(feature = "sqlite")]
pub use credentials::SQLiteCredentialStore;
pub use credentials::{
    CredentialIssuer, CredentialRecord, CredentialStore, MemoryCredentialStore, ScopedCredential,
};
pub use document_parser_flow::{DocumentParserConfig, DocumentProcessResult};
pub use execution::{
    DockerExecutor, DockerPolicy, ExternalExecutionRequest, ExternalExecutionResult,
    ExternalExecutor,
};
pub use governed_tools::{CodexToolMapping, GovernedToolRegistry};
pub use graph_policy_store::GraphPolicyStore;
pub use mcp_boundary::HttpTransport;
pub use mcp_boundary::{
    HttpResponse, McpGateway, McpInvocation, McpServerDescriptor, StreamableHttpMcpGateway,
    StreamableHttpMcpServerDescriptor,
};
pub use observability::{
    InMemoryObservabilitySink, JsonlObservabilitySink, NoopObservabilitySink, ObservabilityEvent,
    ObservabilitySink, TracingObservabilitySink,
};
pub use orchestration::{
    ActionIntent, ActionProposal, AgentOrchestrator, AgentRunResult, ExternalActionDispatcher,
    ModelMessage, ModelProvider, ModelRequest, ModelResponse, ModelUsage,
};
#[cfg(feature = "sqlite")]
pub use policy_store::SQLitePolicyStore;
pub use policy_store::{DelegationRecord, MemoryPolicyStore, PolicyStore};
pub use runner::{
    build_provider, build_runtime, run_agent, run_agent_with_provider, DockerModelProvider,
    ExternalToolSpec, ProviderSpec, RunRequest, ScriptedModelProvider,
};
pub use runtime::{
    decide_runtime_retry_from_core, AgentRuntime, ExecutionResult, ExecutionResultValue,
};
pub use seam::{
    CredentialStore as CredentialStoreSeam, ExternalExecutor as ExternalExecutorSeam,
    ModelProvider as ModelProviderSeam, SeamCredentialStore, SeamExternalExecutor,
    SeamModelProvider,
};
pub use security::{
    AuthorizationDecision, AuthorizationRequest, Capability, CapabilityKey, Delegation,
    EventOutcome, EventPhase, Operation, Principal, PrincipalKind, ProvenanceEvent,
    UntrustedOutput,
};
pub use turns::{InMemoryTurnRecorder, Interruption, InterruptionKind, TurnRecord, TurnRecorder};
