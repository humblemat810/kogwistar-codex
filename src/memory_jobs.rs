use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::Utc;
use codex_protocol::ThreadId;
use codex_state::{Phase2JobClaimOutcome, Stage1JobClaimOutcome};
use kogwistar_store::{GraphMutation, GraphMutationStore, GraphRecord, GraphScope};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::store::{NODES_TABLE, is_tombstoned, metadata, mutation, read_records, scope};

const JOB_KIND_MEMORY_STAGE1: &str = "memory_stage1";
const JOB_RECORD_KIND: &str = "codex.memory.job";
const OUTPUT_RECORD_KIND: &str = "codex.memory.stage1_output";
const JOB_RECORD_PREFIX: &str = "codex.memory.job:memory_stage1:";
const OUTPUT_RECORD_PREFIX: &str = "codex.memory.stage1_output:";
const DEFAULT_RETRY_REMAINING: i64 = 3;

/// Kogwistar-backed mirror of the `StateRuntime` stage-1 memory extraction
/// job lifecycle: ownership-token claims with fresh-lease skipping, output and
/// success-watermark up-to-date checks, retry backoff, a three-attempt budget
/// that advanced input watermarks reset, and a cross-key running cap. Job and
/// output state live as canonical graph records; one operation lock serializes
/// mutations within the process, mirroring the vendor's `BEGIN IMMEDIATE`
/// serialization seam. The global phase-2 consolidation singleton mirrors the
/// vendor claim, heartbeat, and finish lifecycle including cooldown and
/// selection-flag rewriting.
pub struct KogwistarMemoryJobs<S> {
    store: Arc<S>,
    workspace_id: String,
    operation_lock: Arc<Mutex<()>>,
}

impl<S> Clone for KogwistarMemoryJobs<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            workspace_id: self.workspace_id.clone(),
            operation_lock: Arc::clone(&self.operation_lock),
        }
    }
}

/// Persisted stage-1 extraction output for one thread.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stage1OutputRecord {
    pub thread_id: ThreadId,
    pub source_updated_at: i64,
    pub raw_memory: String,
    pub rollout_summary: String,
    pub rollout_slug: Option<String>,
    pub generated_at: i64,
}

/// Persisted stage-1 job row, mirroring the vendor `jobs` columns.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Stage1JobRecord {
    pub status: String,
    pub worker_id: Option<String>,
    pub ownership_token: Option<String>,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
    pub lease_until: Option<i64>,
    pub retry_at: Option<i64>,
    pub retry_remaining: i64,
    pub last_error: Option<String>,
    pub input_watermark: Option<i64>,
    pub last_success_watermark: Option<i64>,
}

impl<S: GraphMutationStore + 'static> KogwistarMemoryJobs<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            workspace_id: workspace_id.into(),
            operation_lock: Arc::new(Mutex::new(())),
        }
    }

    fn scope(&self) -> GraphScope {
        scope(&self.workspace_id)
    }

    async fn apply(&self, mutations: Vec<GraphMutation>) -> Result<()> {
        self.store.apply_graph_mutations_atomic(mutations).await?;
        Ok(())
    }

    async fn read_record(&self, prefix: &str, thread_id: ThreadId) -> Result<Option<GraphRecord>> {
        let records = read_records(
            self.store.as_ref(),
            &self.scope(),
            NODES_TABLE,
            Some(vec![format!("{prefix}{thread_id}")]),
        )
        .await?;
        Ok(records.into_iter().find(|record| !is_tombstoned(record)))
    }

    async fn read_job(&self, thread_id: ThreadId) -> Result<Option<GraphRecord>> {
        self.read_record(JOB_RECORD_PREFIX, thread_id).await
    }

    async fn read_output(&self, thread_id: ThreadId) -> Result<Option<GraphRecord>> {
        self.read_record(OUTPUT_RECORD_PREFIX, thread_id).await
    }

    async fn stage1_job_records(&self) -> Result<Vec<GraphRecord>> {
        Ok(
            read_records(self.store.as_ref(), &self.scope(), NODES_TABLE, None)
                .await?
                .into_iter()
                .filter(|record| {
                    !is_tombstoned(record)
                        && record.metadata.get("codex_kind").and_then(Value::as_str)
                            == Some(JOB_RECORD_KIND)
                })
                .collect(),
        )
    }

    /// Claim the stage-1 job for one thread. Outcomes mirror the vendor SQL:
    /// up-to-date outputs and success watermarks skip, fresh leases owned by
    /// another worker skip as running, future retry times skip as backoff, an
    /// exhausted budget skips, and advanced input watermarks bypass backoff
    /// and exhaustion while resetting the retry budget.
    pub async fn try_claim_stage1_job(
        &self,
        thread_id: ThreadId,
        worker_id: ThreadId,
        source_updated_at: i64,
        lease_seconds: i64,
        max_running_jobs: usize,
    ) -> Result<Stage1JobClaimOutcome> {
        let _guard = self.operation_lock.lock().await;
        let now = Utc::now().timestamp();
        let lease_until = now.saturating_add(lease_seconds.max(0));
        let ownership_token = Uuid::new_v4().to_string();

        if let Some(output) = self.read_output(thread_id).await? {
            let output = output_from_record(&output)?;
            if output.source_updated_at >= source_updated_at {
                return Ok(Stage1JobClaimOutcome::SkippedUpToDate);
            }
        }
        let existing = self.read_job(thread_id).await?;
        let existing_job = existing.as_ref().map(job_from_record);
        if let Some(job) = &existing_job
            && job
                .last_success_watermark
                .is_some_and(|watermark| watermark >= source_updated_at)
        {
            return Ok(Stage1JobClaimOutcome::SkippedUpToDate);
        }
        let input_advances = match existing_job.as_ref().and_then(|job| job.input_watermark) {
            Some(watermark) => source_updated_at > watermark,
            None => true,
        };
        let mut claimable = match &existing_job {
            Some(job) => {
                !lease_fresh(job, now)
                    && (job.retry_at.is_none_or(|retry_at| retry_at <= now) || input_advances)
                    && (job.retry_remaining > 0 || input_advances)
            }
            None => true,
        };
        if claimable {
            let running_excluding_self = self
                .stage1_job_records()
                .await?
                .iter()
                .filter(|record| {
                    record.id != job_record_id(thread_id)
                        && lease_fresh(&job_from_record(record), now)
                })
                .count();
            claimable = running_excluding_self < max_running_jobs;
        }
        if !claimable {
            return Ok(match &existing_job {
                Some(job) if job.retry_remaining <= 0 => {
                    Stage1JobClaimOutcome::SkippedRetryExhausted
                }
                Some(job) if job.retry_at.is_some_and(|retry_at| retry_at > now) => {
                    Stage1JobClaimOutcome::SkippedRetryBackoff
                }
                _ => Stage1JobClaimOutcome::SkippedRunning,
            });
        }
        let mut record = existing.unwrap_or(GraphRecord {
            id: job_record_id(thread_id),
            document: None,
            metadata: Default::default(),
            embedding: None,
        });
        record
            .metadata
            .insert("codex_kind".to_owned(), json!(JOB_RECORD_KIND));
        record
            .metadata
            .insert("job_kind".to_owned(), json!(JOB_KIND_MEMORY_STAGE1));
        record
            .metadata
            .insert("thread_id".to_owned(), json!(thread_id.to_string()));
        record
            .metadata
            .insert("status".to_owned(), json!("running"));
        record
            .metadata
            .insert("worker_id".to_owned(), json!(worker_id.to_string()));
        record
            .metadata
            .insert("ownership_token".to_owned(), json!(ownership_token));
        record.metadata.insert("started_at".to_owned(), json!(now));
        record.metadata.remove("finished_at");
        record
            .metadata
            .insert("lease_until".to_owned(), json!(lease_until));
        record.metadata.remove("retry_at");
        let retry_remaining = if input_advances {
            DEFAULT_RETRY_REMAINING
        } else {
            existing_job
                .as_ref()
                .map_or(DEFAULT_RETRY_REMAINING, |job| job.retry_remaining)
        };
        record
            .metadata
            .insert("retry_remaining".to_owned(), json!(retry_remaining));
        record.metadata.remove("last_error");
        record
            .metadata
            .insert("input_watermark".to_owned(), json!(source_updated_at));
        self.apply(vec![mutation(&self.scope(), "node", "REPLACE", record)])
            .await?;
        Ok(Stage1JobClaimOutcome::Claimed { ownership_token })
    }

    /// Mark a claimed job successful and upsert its output. The job update is
    /// ownership-guarded; the output upsert only replaces when the supplied
    /// source is at least as new as the persisted output.
    pub async fn mark_stage1_job_succeeded(
        &self,
        thread_id: ThreadId,
        ownership_token: &str,
        source_updated_at: i64,
        raw_memory: &str,
        rollout_summary: &str,
        rollout_slug: Option<&str>,
    ) -> Result<bool> {
        let _guard = self.operation_lock.lock().await;
        let Some(mut job) = self.read_job(thread_id).await? else {
            return Ok(false);
        };
        if !owned_running(&job, ownership_token) {
            return Ok(false);
        }
        let now = Utc::now().timestamp();
        finish_job(&mut job, "done", now);
        let mut mutations = vec![mutation(&self.scope(), "node", "REPLACE", job)];
        let replaces = match self.read_output(thread_id).await? {
            Some(record) => source_updated_at >= output_from_record(&record)?.source_updated_at,
            None => true,
        };
        if replaces {
            mutations.push(mutation(
                &self.scope(),
                "node",
                "REPLACE",
                GraphRecord {
                    id: output_record_id(thread_id),
                    document: None,
                    metadata: metadata([
                        ("codex_kind".to_owned(), json!(OUTPUT_RECORD_KIND)),
                        ("thread_id".to_owned(), json!(thread_id.to_string())),
                        ("source_updated_at".to_owned(), json!(source_updated_at)),
                        ("raw_memory".to_owned(), json!(raw_memory)),
                        ("rollout_summary".to_owned(), json!(rollout_summary)),
                        ("rollout_slug".to_owned(), json!(rollout_slug)),
                        ("generated_at".to_owned(), json!(now)),
                    ]),
                    embedding: None,
                },
            ));
        }
        self.apply(mutations).await?;
        Ok(true)
    }

    /// Mark a claimed job successful when extraction produced no output. An
    /// existing output is tombstoned; the job update stays ownership-guarded.
    pub async fn mark_stage1_job_succeeded_no_output(
        &self,
        thread_id: ThreadId,
        ownership_token: &str,
    ) -> Result<bool> {
        let _guard = self.operation_lock.lock().await;
        let Some(mut job) = self.read_job(thread_id).await? else {
            return Ok(false);
        };
        if !owned_running(&job, ownership_token) {
            return Ok(false);
        }
        let now = Utc::now().timestamp();
        finish_job(&mut job, "done", now);
        let mut mutations = vec![mutation(&self.scope(), "node", "REPLACE", job)];
        if let Some(mut output) = self.read_output(thread_id).await? {
            output
                .metadata
                .insert("lifecycle_status".to_owned(), json!("tombstoned"));
            mutations.push(mutation(&self.scope(), "node", "TOMBSTONE", output));
        }
        self.apply(mutations).await?;
        Ok(true)
    }

    /// Mark a claimed job failed: schedule retry backoff, spend one retry, and
    /// keep the ownership guard.
    pub async fn mark_stage1_job_failed(
        &self,
        thread_id: ThreadId,
        ownership_token: &str,
        failure_reason: &str,
        retry_delay_seconds: i64,
    ) -> Result<bool> {
        let _guard = self.operation_lock.lock().await;
        let Some(mut record) = self.read_job(thread_id).await? else {
            return Ok(false);
        };
        if !owned_running(&record, ownership_token) {
            return Ok(false);
        }
        let now = Utc::now().timestamp();
        let retry_remaining = job_from_record(&record).retry_remaining - 1;
        record.metadata.insert("status".to_owned(), json!("error"));
        record.metadata.insert("finished_at".to_owned(), json!(now));
        record.metadata.remove("lease_until");
        record.metadata.insert(
            "retry_at".to_owned(),
            json!(now.saturating_add(retry_delay_seconds.max(0))),
        );
        record
            .metadata
            .insert("retry_remaining".to_owned(), json!(retry_remaining));
        record
            .metadata
            .insert("last_error".to_owned(), json!(failure_reason));
        self.apply(vec![mutation(&self.scope(), "node", "REPLACE", record)])
            .await?;
        Ok(true)
    }

    /// Read one persisted stage-1 job row.
    pub async fn get_stage1_job(&self, thread_id: ThreadId) -> Result<Option<Stage1JobRecord>> {
        Ok(self
            .read_job(thread_id)
            .await?
            .as_ref()
            .map(job_from_record))
    }

    /// Read one persisted stage-1 output row.
    pub async fn get_stage1_output(
        &self,
        thread_id: ThreadId,
    ) -> Result<Option<Stage1OutputRecord>> {
        let Some(record) = self.read_output(thread_id).await? else {
            return Ok(None);
        };
        Ok(Some(output_from_record(&record)?))
    }
}

fn job_record_id(thread_id: ThreadId) -> String {
    format!("{JOB_RECORD_PREFIX}{thread_id}")
}

fn output_record_id(thread_id: ThreadId) -> String {
    format!("{OUTPUT_RECORD_PREFIX}{thread_id}")
}

fn lease_fresh(job: &Stage1JobRecord, now: i64) -> bool {
    job.status == "running" && job.lease_until.is_some_and(|until| until > now)
}

fn owned_running(job: &GraphRecord, ownership_token: &str) -> bool {
    let job = job_from_record(job);
    job.status == "running" && job.ownership_token.as_deref() == Some(ownership_token)
}

fn finish_job(job: &mut GraphRecord, status: &str, now: i64) {
    job.metadata.insert("status".to_owned(), json!(status));
    job.metadata.insert("finished_at".to_owned(), json!(now));
    job.metadata.remove("lease_until");
    job.metadata.remove("last_error");
    if let Some(watermark) = job.metadata.get("input_watermark").and_then(Value::as_i64) {
        job.metadata
            .insert("last_success_watermark".to_owned(), json!(watermark));
    }
}

fn job_from_record(record: &GraphRecord) -> Stage1JobRecord {
    Stage1JobRecord {
        status: record
            .metadata
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        worker_id: string_field(record, "worker_id"),
        ownership_token: string_field(record, "ownership_token"),
        started_at: integer_field(record, "started_at"),
        finished_at: integer_field(record, "finished_at"),
        lease_until: integer_field(record, "lease_until"),
        retry_at: integer_field(record, "retry_at"),
        retry_remaining: record
            .metadata
            .get("retry_remaining")
            .and_then(Value::as_i64)
            .unwrap_or_default(),
        last_error: string_field(record, "last_error"),
        input_watermark: integer_field(record, "input_watermark"),
        last_success_watermark: integer_field(record, "last_success_watermark"),
    }
}

fn output_from_record(record: &GraphRecord) -> Result<Stage1OutputRecord> {
    Ok(Stage1OutputRecord {
        thread_id: ThreadId::from_string(
            record
                .metadata
                .get("thread_id")
                .and_then(Value::as_str)
                .unwrap_or_default(),
        )
        .context("stage-1 output record carries an invalid thread id")?,
        source_updated_at: record
            .metadata
            .get("source_updated_at")
            .and_then(Value::as_i64)
            .context("stage-1 output record is missing source_updated_at")?,
        raw_memory: record
            .metadata
            .get("raw_memory")
            .and_then(Value::as_str)
            .context("stage-1 output record is missing raw_memory")?
            .to_owned(),
        rollout_summary: record
            .metadata
            .get("rollout_summary")
            .and_then(Value::as_str)
            .context("stage-1 output record is missing rollout_summary")?
            .to_owned(),
        rollout_slug: string_field(record, "rollout_slug"),
        generated_at: record
            .metadata
            .get("generated_at")
            .and_then(Value::as_i64)
            .context("stage-1 output record is missing generated_at")?,
    })
}

fn string_field(record: &GraphRecord, key: &str) -> Option<String> {
    record
        .metadata
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn integer_field(record: &GraphRecord, key: &str) -> Option<i64> {
    record.metadata.get(key).and_then(Value::as_i64)
}

const JOB_KIND_MEMORY_CONSOLIDATE_GLOBAL: &str = "memory_consolidate_global";
const PHASE2_JOB_RECORD_ID: &str = "codex.memory.job:memory_consolidate_global:global";
const PHASE2_SUCCESS_COOLDOWN_SECONDS: i64 = 6 * 60 * 60;

/// Persisted singleton global phase-2 consolidation job row. Structurally
/// identical to the stage-1 row: the vendor stores both job kinds in the same
/// `jobs` table.
pub type Phase2JobRecord = Stage1JobRecord;

impl<S: GraphMutationStore + 'static> KogwistarMemoryJobs<S> {
    async fn read_phase2_record(&self) -> Result<Option<GraphRecord>> {
        let records = read_records(
            self.store.as_ref(),
            &self.scope(),
            NODES_TABLE,
            Some(vec![PHASE2_JOB_RECORD_ID.to_owned()]),
        )
        .await?;
        Ok(records.into_iter().find(|record| !is_tombstoned(record)))
    }

    async fn phase2_output_records(&self) -> Result<Vec<GraphRecord>> {
        Ok(
            read_records(self.store.as_ref(), &self.scope(), NODES_TABLE, None)
                .await?
                .into_iter()
                .filter(|record| {
                    !is_tombstoned(record)
                        && record.metadata.get("codex_kind").and_then(Value::as_str)
                            == Some(OUTPUT_RECORD_KIND)
                })
                .collect(),
        )
    }

    /// Enqueue (or re-arm) the singleton global consolidation job. Mirrors the
    /// vendor upsert: a running row stays running with its backoff, any other
    /// row becomes pending, the retry budget never shrinks, and the input
    /// watermark adopts a newer argument or otherwise advances by one so a
    /// stale enqueue still requests work.
    pub async fn enqueue_global_consolidation(&self, input_watermark: i64) -> Result<()> {
        let _guard = self.operation_lock.lock().await;
        let Some(mut record) = self.read_phase2_record().await? else {
            let mut fresh = GraphRecord {
                id: PHASE2_JOB_RECORD_ID.to_owned(),
                document: None,
                metadata: Default::default(),
                embedding: None,
            };
            fresh
                .metadata
                .insert("codex_kind".to_owned(), json!(JOB_RECORD_KIND));
            fresh.metadata.insert(
                "job_kind".to_owned(),
                json!(JOB_KIND_MEMORY_CONSOLIDATE_GLOBAL),
            );
            fresh.metadata.insert("status".to_owned(), json!("pending"));
            fresh
                .metadata
                .insert("retry_remaining".to_owned(), json!(DEFAULT_RETRY_REMAINING));
            fresh
                .metadata
                .insert("input_watermark".to_owned(), json!(input_watermark));
            fresh
                .metadata
                .insert("last_success_watermark".to_owned(), json!(0));
            return self
                .apply(vec![mutation(&self.scope(), "node", "REPLACE", fresh)])
                .await;
        };
        let job = job_from_record(&record);
        record
            .metadata
            .insert("codex_kind".to_owned(), json!(JOB_RECORD_KIND));
        record.metadata.insert(
            "job_kind".to_owned(),
            json!(JOB_KIND_MEMORY_CONSOLIDATE_GLOBAL),
        );
        record.metadata.insert(
            "status".to_owned(),
            json!(if job.status == "running" {
                "running"
            } else {
                "pending"
            }),
        );
        if job.status != "running" {
            record.metadata.remove("retry_at");
        }
        record.metadata.insert(
            "retry_remaining".to_owned(),
            json!(job.retry_remaining.max(DEFAULT_RETRY_REMAINING)),
        );
        let current_watermark = job.input_watermark.unwrap_or(0);
        record.metadata.insert(
            "input_watermark".to_owned(),
            json!(if input_watermark > current_watermark {
                input_watermark
            } else {
                current_watermark.saturating_add(1)
            }),
        );
        self.apply(vec![mutation(&self.scope(), "node", "REPLACE", record)])
            .await
    }

    /// Claim the singleton global phase-2 consolidation job. Mirrors the
    /// vendor ordering: retry backoff first, then a fresh running lease, then
    /// the six-hour post-success cooldown; otherwise the row flips to running
    /// with a fresh ownership token and lease. Phase-2 claims ignore the
    /// retry budget, unlike stage 1.
    pub async fn try_claim_global_phase2_job(
        &self,
        worker_id: ThreadId,
        lease_seconds: i64,
    ) -> Result<Phase2JobClaimOutcome> {
        let _guard = self.operation_lock.lock().await;
        let now = Utc::now().timestamp();
        let lease_until = now.saturating_add(lease_seconds.max(0));
        let cooldown_cutoff = now.saturating_sub(PHASE2_SUCCESS_COOLDOWN_SECONDS);
        let ownership_token = Uuid::new_v4().to_string();

        let Some(mut record) = self.read_phase2_record().await? else {
            let mut fresh = GraphRecord {
                id: PHASE2_JOB_RECORD_ID.to_owned(),
                document: None,
                metadata: Default::default(),
                embedding: None,
            };
            fresh
                .metadata
                .insert("codex_kind".to_owned(), json!(JOB_RECORD_KIND));
            fresh.metadata.insert(
                "job_kind".to_owned(),
                json!(JOB_KIND_MEMORY_CONSOLIDATE_GLOBAL),
            );
            fresh.metadata.insert("status".to_owned(), json!("running"));
            fresh
                .metadata
                .insert("worker_id".to_owned(), json!(worker_id.to_string()));
            fresh
                .metadata
                .insert("ownership_token".to_owned(), json!(ownership_token));
            fresh.metadata.insert("started_at".to_owned(), json!(now));
            fresh
                .metadata
                .insert("lease_until".to_owned(), json!(lease_until));
            fresh
                .metadata
                .insert("retry_remaining".to_owned(), json!(DEFAULT_RETRY_REMAINING));
            fresh
                .metadata
                .insert("input_watermark".to_owned(), json!(0));
            fresh
                .metadata
                .insert("last_success_watermark".to_owned(), json!(0));
            self.apply(vec![mutation(&self.scope(), "node", "REPLACE", fresh)])
                .await?;
            return Ok(Phase2JobClaimOutcome::Claimed {
                ownership_token,
                input_watermark: 0,
            });
        };
        let job = job_from_record(&record);
        if job.retry_at.is_some_and(|retry_at| retry_at > now) {
            return Ok(Phase2JobClaimOutcome::SkippedRetryUnavailable);
        }
        if job.status == "running" && job.lease_until.is_some_and(|lease_until| lease_until > now) {
            return Ok(Phase2JobClaimOutcome::SkippedRunning);
        }
        if job.last_error.is_none()
            && job
                .finished_at
                .is_some_and(|finished_at| finished_at > cooldown_cutoff)
        {
            return Ok(Phase2JobClaimOutcome::SkippedCooldown);
        }
        record
            .metadata
            .insert("status".to_owned(), json!("running"));
        record
            .metadata
            .insert("worker_id".to_owned(), json!(worker_id.to_string()));
        record
            .metadata
            .insert("ownership_token".to_owned(), json!(ownership_token));
        record.metadata.insert("started_at".to_owned(), json!(now));
        record.metadata.remove("finished_at");
        record
            .metadata
            .insert("lease_until".to_owned(), json!(lease_until));
        record.metadata.remove("retry_at");
        record.metadata.remove("last_error");
        self.apply(vec![mutation(&self.scope(), "node", "REPLACE", record)])
            .await?;
        Ok(Phase2JobClaimOutcome::Claimed {
            ownership_token,
            input_watermark: job.input_watermark.unwrap_or(0),
        })
    }

    /// Extend the lease of an owned running global phase-2 job.
    pub async fn heartbeat_global_phase2_job(
        &self,
        ownership_token: &str,
        lease_seconds: i64,
    ) -> Result<bool> {
        let _guard = self.operation_lock.lock().await;
        let Some(mut record) = self.read_phase2_record().await? else {
            return Ok(false);
        };
        let job = job_from_record(&record);
        if job.status != "running" || job.ownership_token.as_deref() != Some(ownership_token) {
            return Ok(false);
        }
        let lease_until = Utc::now().timestamp().saturating_add(lease_seconds.max(0));
        record
            .metadata
            .insert("lease_until".to_owned(), json!(lease_until));
        self.apply(vec![mutation(&self.scope(), "node", "REPLACE", record)])
            .await?;
        Ok(true)
    }

    /// Mark the owned running global phase-2 job successful. Mirrors the
    /// vendor transaction: the job flips to done with the success watermark
    /// advanced as a maximum, then every flagged stage-1 output loses its
    /// selection flags before the exact selected snapshots are re-marked.
    pub async fn mark_global_phase2_job_succeeded(
        &self,
        ownership_token: &str,
        completed_watermark: i64,
        selected_outputs: &[(ThreadId, i64)],
    ) -> Result<bool> {
        let _guard = self.operation_lock.lock().await;
        let Some(mut job) = self.read_phase2_record().await? else {
            return Ok(false);
        };
        if !owned_running(&job, ownership_token) {
            return Ok(false);
        }
        let now = Utc::now().timestamp();
        job.metadata.insert("status".to_owned(), json!("done"));
        job.metadata.insert("finished_at".to_owned(), json!(now));
        job.metadata.remove("lease_until");
        job.metadata.remove("last_error");
        let last_success_watermark = job_from_record(&job)
            .last_success_watermark
            .unwrap_or(0)
            .max(completed_watermark);
        job.metadata.insert(
            "last_success_watermark".to_owned(),
            json!(last_success_watermark),
        );
        let mut mutations = vec![mutation(&self.scope(), "node", "REPLACE", job)];
        for mut record in self.phase2_output_records().await? {
            let flagged = record
                .metadata
                .get("selected_for_phase2")
                .and_then(Value::as_bool)
                == Some(true)
                || record
                    .metadata
                    .contains_key("selected_for_phase2_source_updated_at");
            if !flagged {
                continue;
            }
            record.metadata.remove("selected_for_phase2");
            record
                .metadata
                .remove("selected_for_phase2_source_updated_at");
            mutations.push(mutation(&self.scope(), "node", "REPLACE", record));
        }
        for (thread_id, source_updated_at) in selected_outputs {
            let Some(mut record) = self.read_output(*thread_id).await? else {
                continue;
            };
            if record
                .metadata
                .get("source_updated_at")
                .and_then(Value::as_i64)
                != Some(*source_updated_at)
            {
                continue;
            }
            record
                .metadata
                .insert("selected_for_phase2".to_owned(), json!(true));
            record.metadata.insert(
                "selected_for_phase2_source_updated_at".to_owned(),
                json!(source_updated_at),
            );
            mutations.push(mutation(&self.scope(), "node", "REPLACE", record));
        }
        self.apply(mutations).await?;
        Ok(true)
    }

    /// Mark the owned running global phase-2 job failed: schedule retry
    /// backoff and spend one retry without going below zero.
    pub async fn mark_global_phase2_job_failed(
        &self,
        ownership_token: &str,
        failure_reason: &str,
        retry_delay_seconds: i64,
    ) -> Result<bool> {
        self.fail_phase2_record(ownership_token, failure_reason, retry_delay_seconds, false)
            .await
    }

    /// Fallback failure finalization for a stuck global phase-2 row: matches
    /// the supplied ownership token or a missing one, which recovers an
    /// unowned running row.
    pub async fn mark_global_phase2_job_failed_if_unowned(
        &self,
        ownership_token: &str,
        failure_reason: &str,
        retry_delay_seconds: i64,
    ) -> Result<bool> {
        self.fail_phase2_record(ownership_token, failure_reason, retry_delay_seconds, true)
            .await
    }

    async fn fail_phase2_record(
        &self,
        ownership_token: &str,
        failure_reason: &str,
        retry_delay_seconds: i64,
        allow_unowned: bool,
    ) -> Result<bool> {
        let _guard = self.operation_lock.lock().await;
        let Some(mut record) = self.read_phase2_record().await? else {
            return Ok(false);
        };
        let job = job_from_record(&record);
        let owned = job.status == "running"
            && (job.ownership_token.as_deref() == Some(ownership_token)
                || (allow_unowned && job.ownership_token.is_none()));
        if !owned {
            return Ok(false);
        }
        let now = Utc::now().timestamp();
        record.metadata.insert("status".to_owned(), json!("error"));
        record.metadata.insert("finished_at".to_owned(), json!(now));
        record.metadata.remove("lease_until");
        record.metadata.insert(
            "retry_at".to_owned(),
            json!(now.saturating_add(retry_delay_seconds.max(0))),
        );
        record.metadata.insert(
            "retry_remaining".to_owned(),
            json!(job.retry_remaining.saturating_sub(1).max(0)),
        );
        record
            .metadata
            .insert("last_error".to_owned(), json!(failure_reason));
        self.apply(vec![mutation(&self.scope(), "node", "REPLACE", record)])
            .await?;
        Ok(true)
    }

    /// Read the persisted singleton global phase-2 job row.
    pub async fn get_phase2_job(&self) -> Result<Option<Phase2JobRecord>> {
        Ok(self
            .read_phase2_record()
            .await?
            .as_ref()
            .map(job_from_record))
    }
}
