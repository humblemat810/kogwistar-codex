use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use codex_protocol::ThreadId;
use codex_state::Phase2JobClaimOutcome;
use kogwistar_store::GraphMutationStore;

use crate::memory_jobs::{KogwistarMemoryJobs, Stage1OutputRecord};

/// Filesystem seam for the vendor phase-2 memory workspace: the git baseline
/// repository that receives synced stage-1 inputs, the diff file handed to the
/// consolidation agent, and the consolidation artifacts validated before the
/// baseline is reset. The vendor implements this with
/// `prepare_memory_workspace`, `sync_phase2_workspace_inputs`,
/// `memory_workspace_diff`, `write_workspace_diff`,
/// `validate_consolidation_artifacts_for_version`, and
/// `reset_memory_workspace_baseline` over the on-disk memories root.
#[async_trait]
pub trait Phase2Workspace: Send + Sync {
    /// Ensure the memories root has a git baseline repository.
    async fn prepare(&self) -> Result<()>;

    /// Sync the current inputs into the workspace and report whether the
    /// workspace actually changed.
    async fn sync_inputs(&self, inputs: &[Stage1OutputRecord]) -> Result<bool>;

    /// Probe whether existing consolidation artifacts are valid without
    /// failing; the no-changes branch only uses this as a condition.
    async fn artifacts_valid(&self) -> bool;

    /// Persist the workspace diff for the consolidation agent to inspect.
    async fn write_diff(&self) -> Result<()>;

    /// Validate consolidation artifacts after the agent completes.
    async fn validate_artifacts(&self) -> Result<()>;

    /// Reset the workspace baseline after a successful consolidation.
    async fn reset_baseline(&self) -> Result<()>;
}

/// Mirror of the vendor final agent statuses that end the consolidation loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase2AgentStatus {
    Completed,
    Errored,
}

/// Seam for spawning and running the consolidation agent. The vendor spawns a
/// `codex_core` thread locked to the memories root and loops it until a final
/// status; this seam injects the runner so the orchestration contract can be
/// tested without a model runtime.
#[async_trait]
pub trait Phase2AgentRunner: Send + Sync {
    async fn run(
        &self,
        inputs: &[Stage1OutputRecord],
        heartbeat: Arc<dyn Phase2Heartbeat>,
    ) -> Result<Phase2AgentStatus>;
}

/// Lease heartbeat handed to the consolidation agent; `false` means the worker
/// lost ownership of the global job row.
#[async_trait]
pub trait Phase2Heartbeat: Send + Sync {
    async fn beat(&self) -> Result<bool>;
}

/// Worker knobs mirroring the vendor config: identity used on the job row, the
/// lease window, the retry backoff delay, and the phase-2 input selection
/// bounds.
#[derive(Clone, Copy, Debug)]
pub struct Phase2WorkerParams {
    pub worker_id: ThreadId,
    pub lease_seconds: i64,
    pub retry_delay_seconds: i64,
    pub max_raw_memories: usize,
    pub max_unused_days: i64,
}

/// Terminal outcome of one worker attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Phase2RunOutcome {
    Succeeded,
    SucceededNoWorkspaceChanges,
    Failed(&'static str),
    SkippedClaim(&'static str),
    OwnershipLost,
}

struct JobHeartbeat<S>
where
    S: GraphMutationStore + 'static,
{
    jobs: KogwistarMemoryJobs<S>,
    ownership_token: String,
    lease_seconds: i64,
}

#[async_trait]
impl<S> Phase2Heartbeat for JobHeartbeat<S>
where
    S: GraphMutationStore + 'static,
{
    async fn beat(&self) -> Result<bool> {
        self.jobs
            .heartbeat_global_phase2_job(&self.ownership_token, self.lease_seconds)
            .await
    }
}

/// Kogwistar-backed mirror of the vendor phase-2 consolidation worker: claim
/// the singleton global job, prepare and sync the memory workspace, run the
/// consolidation agent under a heartbeat, validate artifacts, confirm
/// ownership before resetting the baseline, and finalize the job row with the
/// vendor failure labels. One call runs exactly one attempt; the background
/// interval loop belongs to the in-process consumer slice.
pub struct Phase2Worker<S>
where
    S: GraphMutationStore + 'static,
{
    jobs: KogwistarMemoryJobs<S>,
    workspace: Arc<dyn Phase2Workspace>,
    agent: Arc<dyn Phase2AgentRunner>,
    params: Phase2WorkerParams,
}

impl<S> Phase2Worker<S>
where
    S: GraphMutationStore + 'static,
{
    pub fn new(
        jobs: KogwistarMemoryJobs<S>,
        workspace: Arc<dyn Phase2Workspace>,
        agent: Arc<dyn Phase2AgentRunner>,
        params: Phase2WorkerParams,
    ) -> Self {
        Self {
            jobs,
            workspace,
            agent,
            params,
        }
    }

    /// Run one consolidation attempt mirroring the vendor `run` flow. The
    /// vendor logs the underlying workspace/agent errors; this seam carries the
    /// vendor failure label in the outcome instead, leaving error reporting to
    /// the consumer that drives the worker.
    pub async fn run_once(&self) -> Result<Phase2RunOutcome> {
        let (ownership_token, claimed_watermark) = match self
            .jobs
            .try_claim_global_phase2_job(self.params.worker_id, self.params.lease_seconds)
            .await?
        {
            Phase2JobClaimOutcome::Claimed {
                ownership_token,
                input_watermark,
            } => (ownership_token, input_watermark),
            Phase2JobClaimOutcome::SkippedRetryUnavailable => {
                return Ok(Phase2RunOutcome::SkippedClaim("skipped_retry_unavailable"));
            }
            Phase2JobClaimOutcome::SkippedCooldown => {
                return Ok(Phase2RunOutcome::SkippedClaim("skipped_cooldown"));
            }
            Phase2JobClaimOutcome::SkippedRunning => {
                return Ok(Phase2RunOutcome::SkippedClaim("skipped_running"));
            }
        };

        if self.workspace.prepare().await.is_err() {
            return Ok(self
                .fail_job(&ownership_token, "failed_prepare_workspace")
                .await);
        }

        let outputs = match self
            .jobs
            .get_phase2_input_selection(self.params.max_raw_memories, self.params.max_unused_days)
            .await
        {
            Ok(outputs) => outputs,
            Err(_) => {
                return Ok(self
                    .fail_job(&ownership_token, "failed_load_stage1_outputs")
                    .await);
            }
        };
        let watermark = outputs
            .iter()
            .map(|output| output.source_updated_at)
            .max()
            .unwrap_or(claimed_watermark)
            .max(claimed_watermark);
        let selected: Vec<(ThreadId, i64)> = outputs
            .iter()
            .map(|output| (output.thread_id, output.source_updated_at))
            .collect();

        let changed = match self.workspace.sync_inputs(&outputs).await {
            Ok(changed) => changed,
            Err(_) => {
                return Ok(self
                    .fail_job(&ownership_token, "failed_sync_workspace_inputs")
                    .await);
            }
        };

        if !changed && self.workspace.artifacts_valid().await {
            self.jobs
                .mark_global_phase2_job_succeeded(&ownership_token, watermark, &selected)
                .await?;
            return Ok(Phase2RunOutcome::SucceededNoWorkspaceChanges);
        }

        if self.workspace.write_diff().await.is_err() {
            return Ok(self
                .fail_job(&ownership_token, "failed_workspace_diff_file")
                .await);
        }

        let heartbeat = Arc::new(JobHeartbeat {
            jobs: self.jobs.clone(),
            ownership_token: ownership_token.clone(),
            lease_seconds: self.params.lease_seconds,
        });
        let status = match self.agent.run(&outputs, heartbeat).await {
            Ok(status) => status,
            Err(_) => {
                return Ok(self.fail_job(&ownership_token, "failed_spawn_agent").await);
            }
        };
        if status != Phase2AgentStatus::Completed {
            return Ok(self.fail_job(&ownership_token, "failed_agent").await);
        }

        if self.workspace.validate_artifacts().await.is_err() {
            return Ok(self
                .fail_job(&ownership_token, "failed_invalid_artifacts")
                .await);
        }

        // Do not reset the workspace baseline when ownership was lost; keep
        // the existing lease until it expires so another worker cannot race a
        // consolidation agent whose shutdown has not completed.
        match self
            .jobs
            .heartbeat_global_phase2_job(&ownership_token, self.params.lease_seconds)
            .await
        {
            Ok(true) => {}
            Ok(false) => return Ok(Phase2RunOutcome::OwnershipLost),
            Err(_) => {
                return Ok(self
                    .fail_job(&ownership_token, "failed_confirm_ownership")
                    .await);
            }
        }

        if self.workspace.reset_baseline().await.is_err() {
            return Ok(self
                .fail_job(&ownership_token, "failed_workspace_commit")
                .await);
        }

        self.jobs
            .mark_global_phase2_job_succeeded(&ownership_token, watermark, &selected)
            .await?;
        Ok(Phase2RunOutcome::Succeeded)
    }

    /// Mirror of the vendor `job::failed`: finalize the owned row, and when
    /// that does not finalize, recover an unowned running row.
    async fn fail_job(&self, ownership_token: &str, reason: &'static str) -> Phase2RunOutcome {
        if matches!(
            self.jobs
                .mark_global_phase2_job_failed(
                    ownership_token,
                    reason,
                    self.params.retry_delay_seconds
                )
                .await,
            Ok(false)
        ) {
            let _ = self
                .jobs
                .mark_global_phase2_job_failed_if_unowned(
                    ownership_token,
                    reason,
                    self.params.retry_delay_seconds,
                )
                .await;
        }
        Phase2RunOutcome::Failed(reason)
    }
}
