//! Binary-facing wiring that binds the real in-process memory consumers
//! (ADR-002) into the startup pipeline behind the injected seam traits.
//!
//! The vendor builds its collaborators from `Config` and the session auth
//! context; this seam carries the model names, memory version, and worker
//! limits as injected values, keeps the completion client and rollout
//! source injectable, and mirrors the vendor startup-claim constants as the
//! default limits.

use std::path::PathBuf;
use std::sync::Arc;

use codex_protocol::{MemoryVersion, ThreadId};
use codex_rollout::INTERACTIVE_SESSION_SOURCES;
use kogwistar_store::GraphMutationStore;

use crate::memory_completion::MemoryCompletionClient;
use crate::memory_consolidation_agent::ConsolidationAgentRunner;
use crate::memory_git_workspace::{GitMemoryWorkspace, SystemGitRunner};
use crate::memory_jobs::KogwistarMemoryJobs;
use crate::memory_phase1_worker::{Phase1Worker, Stage1WorkerParams};
use crate::memory_phase2_worker::{Phase2AgentRunner, Phase2Worker, Phase2WorkerParams};
use crate::memory_rate_limit::{BackendRateLimitGuard, BackendRateLimitSource};
use crate::memory_rollout_extractor::{RolloutSource, RolloutStage1Extractor};
use crate::memory_startup_pipeline::{MemoryStartupParams, MemoryStartupPipeline};

/// Model names and memory version the real consumers run with. The vendor
/// reads `config.memories.extract_model` / `consolidation_model` with
/// provider-preferred-model fallbacks; this seam carries the resolved names.
#[derive(Clone, Debug)]
pub struct MemoryConsumerModels {
    pub extraction: String,
    pub consolidation: String,
    pub version: MemoryVersion,
}

/// Worker limits the real consumers run with. Defaults mirror the vendor
/// startup constants and `MemoriesConfig` defaults.
#[derive(Clone, Debug)]
pub struct MemoryStartupConsumerLimits {
    pub stage1_lease_seconds: i64,
    pub stage1_retry_delay_seconds: i64,
    pub stage1_scan_limit: usize,
    pub stage1_max_claimed: usize,
    pub stage1_max_age_days: i64,
    pub stage1_min_rollout_idle_hours: i64,
    pub stage1_allowed_sources: Vec<String>,
    pub stage2_lease_seconds: i64,
    pub stage2_retry_delay_seconds: i64,
    pub stage2_max_raw_memories: usize,
    pub stage2_max_unused_days: i64,
}

impl Default for MemoryStartupConsumerLimits {
    fn default() -> Self {
        Self {
            stage1_lease_seconds: 3_600,
            stage1_retry_delay_seconds: 3_600,
            stage1_scan_limit: 5_000,
            stage1_max_claimed: 2,
            stage1_max_age_days: 10,
            stage1_min_rollout_idle_hours: 6,
            stage1_allowed_sources: INTERACTIVE_SESSION_SOURCES
                .iter()
                .map(ToString::to_string)
                .collect(),
            stage2_lease_seconds: 3_600,
            stage2_retry_delay_seconds: 3_600,
            stage2_max_raw_memories: 256,
            stage2_max_unused_days: 30,
        }
    }
}

/// Builds the startup pipeline wired to the real ADR-002 consumers: the
/// rollout stage-1 extractor, the lightweight consolidation agent, the
/// git-baseline workspace, and the backend rate-limit guard. The returned
/// pipeline is ready for `run_once` or `spawn` exactly like the injected
/// fake surfaces used by the contract tests.
#[allow(clippy::too_many_arguments)]
pub fn build_memory_startup_pipeline<S, C, R>(
    backend: Arc<S>,
    workspace_id: impl Into<String>,
    memory_root: PathBuf,
    completion: Arc<C>,
    rollout_source: Arc<R>,
    models: MemoryConsumerModels,
    params: MemoryStartupParams,
    limits: MemoryStartupConsumerLimits,
    rate_limit_source: Option<Arc<dyn BackendRateLimitSource>>,
    min_rate_limit_percent: i64,
    phase2_agent: Option<Arc<dyn Phase2AgentRunner>>,
) -> Arc<MemoryStartupPipeline<S>>
where
    S: GraphMutationStore + 'static,
    C: MemoryCompletionClient + 'static,
    R: RolloutSource + 'static,
{
    let jobs = KogwistarMemoryJobs::new(Arc::clone(&backend), workspace_id);
    let worker_id = ThreadId::new();
    let completion: Arc<dyn MemoryCompletionClient> = completion.clone();
    let extractor = RolloutStage1Extractor::new(
        rollout_source,
        Arc::clone(&completion),
        models.extraction.clone(),
        models.version,
    );
    let phase1 = Phase1Worker::new(
        jobs.clone(),
        Arc::new(extractor),
        Stage1WorkerParams {
            worker_id,
            lease_seconds: limits.stage1_lease_seconds,
            retry_delay_seconds: limits.stage1_retry_delay_seconds,
            scan_limit: limits.stage1_scan_limit,
            max_claimed: limits.stage1_max_claimed,
            max_age_days: limits.stage1_max_age_days,
            min_rollout_idle_hours: limits.stage1_min_rollout_idle_hours,
            allowed_sources: limits.stage1_allowed_sources.clone(),
        },
    );
    let agent: Arc<dyn Phase2AgentRunner> = phase2_agent.unwrap_or_else(|| {
        Arc::new(ConsolidationAgentRunner::new(
            completion,
            models.consolidation.clone(),
            memory_root.clone(),
        ))
    });
    let workspace = Arc::new(GitMemoryWorkspace::new(
        memory_root,
        Arc::new(SystemGitRunner),
        models.version,
    ));
    let phase2 = Phase2Worker::new(
        jobs.clone(),
        workspace,
        agent,
        Phase2WorkerParams {
            worker_id,
            lease_seconds: limits.stage2_lease_seconds,
            retry_delay_seconds: limits.stage2_retry_delay_seconds,
            max_raw_memories: limits.stage2_max_raw_memories,
            max_unused_days: limits.stage2_max_unused_days,
        },
    );
    let rate_limit = Arc::new(BackendRateLimitGuard::new(
        rate_limit_source,
        min_rate_limit_percent,
    ));
    Arc::new(MemoryStartupPipeline::new(
        jobs, phase1, phase2, rate_limit, params,
    ))
}
