use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use codex_protocol::ThreadId;
use kogwistar_store::GraphMutationStore;

use crate::memory_jobs::{KogwistarMemoryJobs, Stage1StartupClaim, Stage1StartupClaimParams};

/// The extraction result for one claimed stage-1 job, mirroring the vendor
/// `StageOneOutput` parse result: raw memory may be absent, an empty raw
/// memory or an empty rollout summary routes the job to the no-output path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stage1Extraction {
    pub raw_memory: Option<String>,
    pub rollout_summary: String,
    pub rollout_slug: Option<String>,
}

/// Seam for the vendor stage-1 extraction sampling: read the rollout, build
/// the extraction prompt, stream it to the model, and parse the structured
/// output. The vendor implements this with `job::sample` over the rollout
/// file; this seam injects the extractor so the orchestration contract can be
/// tested without a model runtime.
#[async_trait]
pub trait Stage1Extractor: Send + Sync {
    async fn extract(&self, claim: &Stage1StartupClaim) -> Result<Stage1Extraction>;
}

/// Worker knobs mirroring the vendor startup-claim configuration: identity
/// used as the claiming worker, the job lease, the retry backoff delay, and
/// the startup scan bounds.
#[derive(Clone, Debug)]
pub struct Stage1WorkerParams {
    pub worker_id: ThreadId,
    pub lease_seconds: i64,
    pub retry_delay_seconds: i64,
    pub scan_limit: usize,
    pub max_claimed: usize,
    pub max_age_days: i64,
    pub min_rollout_idle_hours: i64,
    pub allowed_sources: Vec<String>,
}

/// Aggregate of one startup run, mirroring the vendor `aggregate_stats`
/// counters emitted for the phase-1 jobs metric.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stage1RunSummary {
    pub claimed: usize,
    pub succeeded_with_output: usize,
    pub succeeded_no_output: usize,
    pub failed: usize,
}

/// Kogwistar-backed mirror of the vendor phase-1 extraction worker: claim the
/// startup jobs, run the injected extractor per claim, and finalize each job
/// with the vendor success, no-output, and failure paths. One call runs one
/// startup batch; the vendor's rate-limit guard, request-context building,
/// and metrics emission belong to the in-process consumer slice.
pub struct Phase1Worker<S>
where
    S: GraphMutationStore + 'static,
{
    jobs: KogwistarMemoryJobs<S>,
    extractor: Arc<dyn Stage1Extractor>,
    params: Stage1WorkerParams,
}

impl<S> Phase1Worker<S>
where
    S: GraphMutationStore + 'static,
{
    pub fn new(
        jobs: KogwistarMemoryJobs<S>,
        extractor: Arc<dyn Stage1Extractor>,
        params: Stage1WorkerParams,
    ) -> Self {
        Self {
            jobs,
            extractor,
            params,
        }
    }

    /// Run one startup extraction batch. Two deliberate seam deviations: the
    /// vendor swallows claim/store errors with a warning and returns, while
    /// this seam propagates them so the consumer can decide; and the vendor
    /// runs claims with bounded parallelism, while this seam runs them
    /// sequentially to keep per-job ownership ordering deterministic.
    pub async fn run_once(&self) -> Result<Stage1RunSummary> {
        let claims = self
            .jobs
            .claim_stage1_jobs_for_startup(
                self.params.worker_id,
                Stage1StartupClaimParams {
                    scan_limit: self.params.scan_limit,
                    max_claimed: self.params.max_claimed,
                    max_age_days: self.params.max_age_days,
                    min_rollout_idle_hours: self.params.min_rollout_idle_hours,
                    allowed_sources: &self.params.allowed_sources,
                    lease_seconds: self.params.lease_seconds,
                },
            )
            .await?;
        let mut summary = Stage1RunSummary {
            claimed: claims.len(),
            ..Default::default()
        };
        for claim in &claims {
            let extraction = match self.extractor.extract(claim).await {
                Ok(extraction) => extraction,
                Err(err) => {
                    // The vendor records the dynamic error text as the
                    // failure reason.
                    let _ = self
                        .jobs
                        .mark_stage1_job_failed(
                            claim.thread_id,
                            &claim.ownership_token,
                            &err.to_string(),
                            self.params.retry_delay_seconds,
                        )
                        .await;
                    summary.failed += 1;
                    continue;
                }
            };
            let no_output = extraction.raw_memory.as_ref().is_some_and(String::is_empty)
                || extraction.rollout_summary.is_empty();
            if no_output {
                if self
                    .jobs
                    .mark_stage1_job_succeeded_no_output(claim.thread_id, &claim.ownership_token)
                    .await?
                {
                    summary.succeeded_no_output += 1;
                } else {
                    summary.failed += 1;
                }
                continue;
            }
            let succeeded = self
                .jobs
                .mark_stage1_job_succeeded(
                    claim.thread_id,
                    &claim.ownership_token,
                    claim.source_updated_at,
                    extraction.raw_memory.as_deref().unwrap_or_default(),
                    &extraction.rollout_summary,
                    extraction.rollout_slug.as_deref(),
                )
                .await?;
            if succeeded {
                summary.succeeded_with_output += 1;
            } else {
                summary.failed += 1;
            }
        }
        Ok(summary)
    }
}
