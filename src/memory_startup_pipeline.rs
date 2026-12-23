use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;

use crate::memory_jobs::KogwistarMemoryJobs;
use crate::memory_phase1_worker::{Phase1Worker, Stage1RunSummary};
use crate::memory_phase2_worker::{Phase2RunOutcome, Phase2Worker};
use kogwistar_store::GraphMutationStore;

/// Startup gate flags and retention knobs the consumer derives from the real
/// Codex configuration. The vendor gates on `config.ephemeral`, the
/// `MemoryTool` feature flag, and `source.is_non_root_agent()`; this seam
/// carries those decisions as injected values because the consumer owns the
/// call boundary.
#[derive(Clone, Copy, Debug)]
pub struct MemoryStartupParams {
    pub ephemeral: bool,
    pub memory_tool_enabled: bool,
    pub non_root_agent: bool,
    pub prune_max_unused_days: i64,
    pub prune_limit: usize,
}

/// Injected rate-limit guard mirroring the vendor backend quota check. The
/// orchestrator treats a guard error as fail-open, mirroring the vendor's
/// `unwrap_or(true)`, so a backend outage never blocks the memory pipeline.
#[async_trait]
pub trait RateLimitGuard: Send + Sync {
    async fn rate_limits_ok(&self) -> Result<bool>;
}

/// Outcome of one startup pipeline attempt. The vendor emits metrics for the
/// skip and completion paths; this seam returns the counts to the consumer
/// instead, leaving metrics reporting to the caller.
#[derive(Clone, Debug, PartialEq)]
pub enum MemoryStartupOutcome {
    SkippedStartupGate,
    SkippedRateLimit {
        pruned: usize,
    },
    Completed {
        pruned: usize,
        stage1: Stage1RunSummary,
        stage2: Phase2RunOutcome,
    },
}

/// Kogwistar-backed mirror of the vendor startup memory pipeline: skip
/// ineligible sessions, prune stale stage-1 outputs, check the rate-limit
/// guard, then run one stage-1 extraction batch and one stage-2 consolidation
/// attempt in the vendor's order. The vendor spawns this pipeline as a
/// background task; `spawn` provides the equivalent entry point and `run_once`
/// keeps a single attempt directly testable.
pub struct MemoryStartupPipeline<S>
where
    S: GraphMutationStore + 'static,
{
    jobs: KogwistarMemoryJobs<S>,
    phase1: Phase1Worker<S>,
    phase2: Phase2Worker<S>,
    rate_limit: Arc<dyn RateLimitGuard>,
    params: MemoryStartupParams,
}

impl<S> MemoryStartupPipeline<S>
where
    S: GraphMutationStore + 'static,
{
    pub fn new(
        jobs: KogwistarMemoryJobs<S>,
        phase1: Phase1Worker<S>,
        phase2: Phase2Worker<S>,
        rate_limit: Arc<dyn RateLimitGuard>,
        params: MemoryStartupParams,
    ) -> Self {
        Self {
            jobs,
            phase1,
            phase2,
            rate_limit,
            params,
        }
    }

    /// Run one startup attempt. Two deliberate seam deviations: the vendor
    /// reads the gate flags from `Config` and the provider auth context, while
    /// this seam carries them as injected values; and the vendor's dual-write
    /// memory-version loop and on-disk layout seeding have no Kogwistar
    /// equivalent here because the workspace is an injected trait.
    pub async fn run_once(&self) -> Result<MemoryStartupOutcome> {
        if self.params.ephemeral || !self.params.memory_tool_enabled || self.params.non_root_agent {
            return Ok(MemoryStartupOutcome::SkippedStartupGate);
        }
        // Clean stale memories before the quota check: pruning does not
        // consume tokens, mirroring the vendor ordering.
        let pruned = self
            .jobs
            .prune_stage1_outputs_for_retention(
                self.params.prune_max_unused_days,
                self.params.prune_limit,
            )
            .await?;
        let guard_ok = self.rate_limit.rate_limits_ok().await.unwrap_or(true);
        if !guard_ok {
            return Ok(MemoryStartupOutcome::SkippedRateLimit { pruned });
        }
        let stage1 = self.phase1.run_once().await?;
        let stage2 = self.phase2.run_once().await?;
        Ok(MemoryStartupOutcome::Completed {
            pruned,
            stage1,
            stage2,
        })
    }

    /// Spawn the pipeline on the current Tokio runtime, mirroring the vendor's
    /// `start_memories_startup_task` background task. The returned handle
    /// resolves to the pipeline outcome so the consumer can log or report
    /// failures instead of the vendor's warning-only error handling.
    pub fn spawn(self: Arc<Self>) -> tokio::task::JoinHandle<Result<MemoryStartupOutcome>> {
        tokio::spawn(async move { (*self).run_once().await })
    }
}
