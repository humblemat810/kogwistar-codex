//! Kogwistar-backed implementations of storage traits defined by OpenAI Codex.
//!
//! The Codex crates are the interface authority. This crate contains no
//! parallel trait definitions and no Python compatibility layer.

mod agent_graph_store;
mod attachment_store;
mod document_parser;
mod e2e_event;
mod fork_preparation;
mod goal_store;
mod governed_document_flow;
mod governed_tool_registry;
mod graph_policy_store;
mod guardian_feedback;
mod history_mcp;
mod history_memory;
mod history_projection;
mod history_summary;
mod llm_wiki_client;
mod log_store;
mod memory_completion;
mod memory_consolidation_agent;
mod memory_git_workspace;
mod memory_jobs;
mod memory_model_provider;
mod memory_phase1_worker;
mod memory_phase2_worker;
mod memory_pipeline;
mod memory_rate_limit;
mod memory_rollout_extractor;
mod memory_startup_pipeline;
mod memory_startup_wiring;
mod model_id_store;
mod original_history;
mod project_store;
mod queue_store;
mod read_state_store;
mod remote_control;
mod state_facade;
mod store;
mod thread_sections;
mod thread_store;

pub use agent_graph_store::KogwistarAgentGraphStore;
pub use attachment_store::KogwistarAttachmentStore;
pub use document_parser::{
    DocumentIngestReport, DocumentParserError, HydratedTextPointer, KogwistarDocumentParser,
    PageIndexProviderConfig, ParsedDocument, SemanticNode,
};
pub use e2e_event::emit_e2e_event;
pub use goal_store::KogwistarGoalStore;
pub use governed_document_flow::GovernedDocumentFlow;
pub use governed_tool_registry::GovernedToolRegistry;
pub use graph_policy_store::GraphPolicyStore;
pub use guardian_feedback::KogwistarGuardianFeedback;
pub use history_mcp::KogwistarHistoryMcpServer;
pub use history_memory::{
    HistoryEdge, HistoryEmbedder, HistoryEvidence, HistoryMemoryError, HistorySearchResult,
    KogwistarHistoryMemory, LexicalEmbedder, OpenAiCompatibleEmbedder,
};
pub use history_summary::history_summary;
pub use llm_wiki_client::{LlmWikiMemoryClient, LlmWikiMemoryError};
pub use log_store::{
    KogwistarLogMaintenance, KogwistarLogStore, KogwistarMaintenanceHandle, LegacyFeedbackLogSource,
};
pub use memory_completion::{
    MemoryCompletionClient, MemoryCompletionRequest, UnavailableMemoryCompletion,
};
pub use memory_consolidation_agent::{
    ConsolidationAgentRunner, ConsolidationThreadPrompt, InternalConsolidationAgentRunner,
    InternalConsolidationThreadRuntime, InternalThreadCleanupContract,
    InternalThreadSourceContract, InternalThreadSpawnRequest, InternalThreadSpawnResult,
    ThreadManagerInternalConsolidationThreadRuntime, build_internal_consolidation_config,
};
pub use memory_git_workspace::{GitMemoryWorkspace, GitRunner, SystemGitRunner};
pub use memory_jobs::{
    KogwistarMemoryJobs, Phase2JobRecord, Stage1JobRecord, Stage1OutputRecord, Stage1StartupClaim,
    Stage1StartupClaimParams,
};
pub use memory_model_provider::ModelModelProviderClient;
pub use memory_phase1_worker::{
    Phase1Worker, Stage1Extraction, Stage1Extractor, Stage1RunSummary, Stage1WorkerParams,
};
pub use memory_phase2_worker::{
    Phase2AgentRunner, Phase2AgentStatus, Phase2Heartbeat, Phase2RunOutcome, Phase2Worker,
    Phase2WorkerParams, Phase2Workspace,
};
pub use memory_pipeline::{KogwistarMemoryPipeline, MemoryAccessGate, MemoryPipelineError};
pub use memory_rate_limit::{BackendRateLimitGuard, BackendRateLimitSource};
pub use memory_rollout_extractor::{RolloutSource, RolloutStage1Extractor, StoreRolloutSource};
pub use memory_startup_pipeline::{
    MemoryStartupOutcome, MemoryStartupParams, MemoryStartupPipeline, RateLimitGuard,
};
pub use memory_startup_wiring::{
    MemoryConsumerModels, MemoryStartupConsumerLimits, build_memory_startup_pipeline,
};
pub use model_id_store::KogwistarSessionModelIdStore;
pub use project_store::KogwistarProjectStore;
pub use queue_store::KogwistarQueueStore;
pub use read_state_store::KogwistarReadStateStore;
pub use remote_control::KogwistarRemoteControl;
pub use state_facade::KogwistarStateFacade;
pub use thread_sections::KogwistarThreadSections;
pub use thread_store::KogwistarThreadStore;
