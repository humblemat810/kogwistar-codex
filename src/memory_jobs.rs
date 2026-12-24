use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::{DateTime, Duration, Utc};
use codex_protocol::ThreadId;
use codex_protocol::protocol::SessionSource;
use codex_state::{Phase2JobClaimOutcome, Stage1JobClaimOutcome};
use kogwistar_store::{GraphMutation, GraphMutationStore, GraphRecord, GraphScope};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::store::{NODES_TABLE, is_tombstoned, mutation, read_records, scope};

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
/// selection-flag rewriting. Startup claims, output usage recording, and
/// retention pruning mirror the vendor scan, usage, and prune SQL. The
/// phase-2 input selection, global output listing, pollution marking, and
/// memory clear mirror the vendor stage-2 data surfaces.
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
    pub usage_count: i64,
    pub last_usage: Option<i64>,
}

/// Parameters mirroring the vendor `Stage1StartupClaimParams` startup scan.
#[derive(Clone, Copy, Debug)]
pub struct Stage1StartupClaimParams<'a> {
    pub scan_limit: usize,
    pub max_claimed: usize,
    pub max_age_days: i64,
    pub min_rollout_idle_hours: i64,
    pub allowed_sources: &'a [String],
    pub lease_seconds: i64,
}

/// A claimed startup stage-1 job. The vendor returns the full thread
/// `ThreadMetadata`; this seam returns the identity the startup worker needs:
/// the thread, the source watermark the claim was made against, and the
/// ownership token guarding the job lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stage1StartupClaim {
    pub thread_id: ThreadId,
    pub source_updated_at: i64,
    pub ownership_token: String,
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
    /// source is at least as new as the persisted output and, like the vendor
    /// column-scoped upsert, preserves usage counters and the phase-2
    /// selection baseline across replacements.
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
        let existing_output = self.read_output(thread_id).await?;
        let replaces = match &existing_output {
            Some(record) => source_updated_at >= output_from_record(record)?.source_updated_at,
            None => true,
        };
        if replaces {
            let mut output_metadata = existing_output
                .as_ref()
                .map(|record| record.metadata.clone())
                .unwrap_or_default();
            output_metadata.insert("codex_kind".to_owned(), json!(OUTPUT_RECORD_KIND));
            output_metadata.insert("thread_id".to_owned(), json!(thread_id.to_string()));
            output_metadata.insert("source_updated_at".to_owned(), json!(source_updated_at));
            output_metadata.insert("raw_memory".to_owned(), json!(raw_memory));
            output_metadata.insert("rollout_summary".to_owned(), json!(rollout_summary));
            output_metadata.insert("rollout_slug".to_owned(), json!(rollout_slug));
            output_metadata.insert("generated_at".to_owned(), json!(now));
            mutations.push(mutation(
                &self.scope(),
                "node",
                "REPLACE",
                GraphRecord {
                    id: output_record_id(thread_id),
                    document: None,
                    metadata: output_metadata,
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

impl<S: GraphMutationStore + 'static> KogwistarMemoryJobs<S> {
    /// Record usage for cited stage-1 outputs. Each thread id increments the
    /// persisted `usage_count` by one and stamps `last_usage` with the current
    /// Unix timestamp; missing rows are ignored, and duplicate ids in one call
    /// accumulate, mirroring repeated vendor SQL updates.
    pub async fn record_stage1_output_usage(&self, thread_ids: &[ThreadId]) -> Result<usize> {
        if thread_ids.is_empty() {
            return Ok(0);
        }
        let _guard = self.operation_lock.lock().await;
        let now = Utc::now().timestamp();
        let mut existing: Vec<(ThreadId, GraphRecord)> = Vec::new();
        for thread_id in thread_ids {
            if existing
                .iter()
                .any(|(existing_id, _)| existing_id == thread_id)
            {
                continue;
            }
            if let Some(record) = self.read_output(*thread_id).await? {
                existing.push((*thread_id, record));
            }
        }
        let mut mutations = Vec::new();
        let mut updated = 0;
        for (thread_id, mut record) in existing {
            let occurrences = thread_ids
                .iter()
                .filter(|candidate| **candidate == thread_id)
                .count();
            let base = integer_field(&record, "usage_count").unwrap_or(0);
            record.metadata.insert(
                "usage_count".to_owned(),
                json!(base.saturating_add(i64::try_from(occurrences).unwrap_or(i64::MAX))),
            );
            record.metadata.insert("last_usage".to_owned(), json!(now));
            mutations.push(mutation(&self.scope(), "node", "REPLACE", record));
            updated += occurrences;
        }
        if mutations.is_empty() {
            return Ok(updated);
        }
        self.apply(mutations).await?;
        Ok(updated)
    }

    /// Select and claim stage-1 startup jobs for stale threads, mirroring the
    /// vendor scan: active, memory-enabled threads whose `updated_at` falls
    /// inside the `[idle, max-age]` window, excluding the current thread and
    /// filtered sources, ordered newest first and bounded by `scan_limit`
    /// before the memory-staleness probe, returning at most `max_claimed`
    /// claims. Each claim delegates to [`Self::try_claim_stage1_job`], so
    /// freshness, lease, backoff, budget, and running-cap skips still apply.
    pub async fn claim_stage1_jobs_for_startup(
        &self,
        current_thread_id: ThreadId,
        params: Stage1StartupClaimParams<'_>,
    ) -> Result<Vec<Stage1StartupClaim>> {
        if params.scan_limit == 0 || params.max_claimed == 0 {
            return Ok(Vec::new());
        }
        let now = Utc::now();
        let max_age_cutoff = (now - Duration::days(params.max_age_days.max(0))).timestamp_millis();
        let idle_cutoff =
            (now - Duration::hours(params.min_rollout_idle_hours.max(0))).timestamp_millis();

        let mut candidates: Vec<StartupCandidate> = Vec::new();
        for record in self.thread_candidate_records().await? {
            let Some(thread_id) = string_field(&record, "thread_id")
                .and_then(|value| ThreadId::from_string(&value).ok())
            else {
                continue;
            };
            if thread_id == current_thread_id || record.metadata.contains_key("archived_at") {
                continue;
            }
            let Some(updated_at) = string_field(&record, "updated_at")
                .and_then(|value| DateTime::parse_from_rfc3339(&value).ok())
            else {
                continue;
            };
            let updated_at_ms = updated_at.timestamp_millis();
            if updated_at_ms < max_age_cutoff || updated_at_ms > idle_cutoff {
                continue;
            }
            if !thread_memory_enabled_from_record(&record) {
                continue;
            }
            if !params.allowed_sources.is_empty() {
                let Some(document) = record.document.as_deref() else {
                    continue;
                };
                let Ok(parsed) = serde_json::from_str::<Value>(document) else {
                    continue;
                };
                let allowed = parsed
                    .get("source")
                    .and_then(|source| serde_json::from_value::<SessionSource>(source.clone()).ok())
                    .and_then(|source| session_source_label(&source))
                    .is_some_and(|source| {
                        params
                            .allowed_sources
                            .iter()
                            .any(|allowed_source| allowed_source == &source)
                    });
                if !allowed {
                    continue;
                }
            }
            candidates.push(StartupCandidate {
                thread_id,
                updated_at_ms,
                source_updated_at: updated_at.timestamp(),
            });
        }
        candidates.sort_by_key(|candidate| std::cmp::Reverse(candidate.updated_at_ms));
        candidates.truncate(params.scan_limit);

        let mut claimed = Vec::new();
        for candidate in candidates {
            if claimed.len() >= params.max_claimed {
                break;
            }
            if !self
                .stage1_source_needs_update(candidate.thread_id, candidate.source_updated_at)
                .await?
            {
                continue;
            }
            if let Stage1JobClaimOutcome::Claimed { ownership_token } = self
                .try_claim_stage1_job(
                    candidate.thread_id,
                    current_thread_id,
                    candidate.source_updated_at,
                    params.lease_seconds,
                    params.max_claimed,
                )
                .await?
            {
                claimed.push(Stage1StartupClaim {
                    thread_id: candidate.thread_id,
                    source_updated_at: candidate.source_updated_at,
                    ownership_token,
                });
            }
        }
        Ok(claimed)
    }

    /// Prunes stale stage-1 outputs while preserving the phase-2 baseline
    /// selection: only unselected rows are considered, recency is
    /// `COALESCE(last_usage, source_updated_at)`, rows older than
    /// `max_unused_days` are pruned stalest-first (recency, then
    /// `source_updated_at`, then thread id), at most `limit` rows.
    pub async fn prune_stage1_outputs_for_retention(
        &self,
        max_unused_days: i64,
        limit: usize,
    ) -> Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        let _guard = self.operation_lock.lock().await;
        let cutoff = (Utc::now() - Duration::days(max_unused_days.max(0))).timestamp();
        let mut stale: Vec<(i64, i64, String, GraphRecord)> = Vec::new();
        for record in self.phase2_output_records().await? {
            let selected = record
                .metadata
                .get("selected_for_phase2")
                .and_then(Value::as_bool)
                == Some(true)
                || record
                    .metadata
                    .contains_key("selected_for_phase2_source_updated_at");
            if selected {
                continue;
            }
            let Some(source_updated_at) = integer_field(&record, "source_updated_at") else {
                continue;
            };
            let recency = integer_field(&record, "last_usage").unwrap_or(source_updated_at);
            if recency >= cutoff {
                continue;
            }
            let thread_key = string_field(&record, "thread_id").unwrap_or_default();
            stale.push((recency, source_updated_at, thread_key, record));
        }
        stale.sort_by(|left, right| {
            left.0
                .cmp(&right.0)
                .then(left.1.cmp(&right.1))
                .then(left.2.cmp(&right.2))
        });
        stale.truncate(limit);
        let mut mutations = Vec::new();
        for (_, _, _, mut record) in stale {
            record
                .metadata
                .insert("lifecycle_status".to_owned(), json!("tombstoned"));
            mutations.push(mutation(&self.scope(), "node", "TOMBSTONE", record));
        }
        let pruned = mutations.len();
        if mutations.is_empty() {
            return Ok(pruned);
        }
        self.apply(mutations).await?;
        Ok(pruned)
    }

    /// Mirrors the vendor `get_phase2_input_selection`: ranks non-empty
    /// stage-1 outputs of memory-enabled threads by usage count, then by
    /// recency inside the unused window, and returns the top `limit` rows in
    /// thread_id ASC order. A row is fresh when its `last_usage` citation is
    /// inside the window or, when never cited, when its `source_updated_at`
    /// is inside the window.
    pub async fn get_phase2_input_selection(
        &self,
        limit: usize,
        max_unused_days: i64,
    ) -> Result<Vec<Stage1OutputRecord>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let _guard = self.operation_lock.lock().await;
        let cutoff = (Utc::now() - Duration::days(max_unused_days.max(0))).timestamp();
        let threads = self.thread_records_by_id().await?;
        let mut ranked: Vec<RankedStage1Output> = Vec::new();
        for record in self.phase2_output_records().await? {
            if !stage1_output_has_content(&record) {
                continue;
            }
            let Some(source_updated_at) = integer_field(&record, "source_updated_at") else {
                continue;
            };
            let recency = match integer_field(&record, "last_usage") {
                Some(value) if value >= cutoff => Some(value),
                None if source_updated_at >= cutoff => Some(source_updated_at),
                _ => None,
            };
            let Some(recency) = recency else {
                continue;
            };
            let thread_key = string_field(&record, "thread_id").unwrap_or_default();
            let Some(thread_record) = threads.get(&thread_key) else {
                continue;
            };
            if !thread_memory_enabled_from_record(thread_record) {
                continue;
            }
            ranked.push(RankedStage1Output {
                usage_count: integer_field(&record, "usage_count").unwrap_or(0),
                recency,
                source_updated_at,
                thread_key,
                record,
            });
        }
        ranked.sort_by_key(|entry| {
            (
                std::cmp::Reverse(entry.usage_count),
                std::cmp::Reverse(entry.recency),
                std::cmp::Reverse(entry.source_updated_at),
                std::cmp::Reverse(entry.thread_key.clone()),
            )
        });
        ranked.truncate(limit);
        let mut selected: Vec<Stage1OutputRecord> = Vec::with_capacity(ranked.len());
        for entry in ranked {
            selected.push(output_from_record(&entry.record)?);
        }
        selected.sort_by_key(|output| output.thread_id.to_string());
        Ok(selected)
    }

    /// Mirrors the vendor `list_stage1_outputs_for_global`: lists non-empty
    /// stage-1 outputs of memory-enabled threads, newest `source_updated_at`
    /// first with thread_id DESC tie-breaks, truncated to `limit`. Unlike the
    /// phase-2 selection, no unused-window filter applies.
    pub async fn list_stage1_outputs_for_global(
        &self,
        limit: usize,
    ) -> Result<Vec<Stage1OutputRecord>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let _guard = self.operation_lock.lock().await;
        let threads = self.thread_records_by_id().await?;
        let mut listed: Vec<(i64, String, GraphRecord)> = Vec::new();
        for record in self.phase2_output_records().await? {
            if !stage1_output_has_content(&record) {
                continue;
            }
            let Some(source_updated_at) = integer_field(&record, "source_updated_at") else {
                continue;
            };
            let thread_key = string_field(&record, "thread_id").unwrap_or_default();
            let Some(thread_record) = threads.get(&thread_key) else {
                continue;
            };
            if !thread_memory_enabled_from_record(thread_record) {
                continue;
            }
            listed.push((source_updated_at, thread_key, record));
        }
        listed.sort_by_key(|entry| {
            (
                std::cmp::Reverse(entry.0),
                std::cmp::Reverse(entry.1.clone()),
            )
        });
        listed.truncate(limit);
        let mut outputs: Vec<Stage1OutputRecord> = Vec::with_capacity(listed.len());
        for (_, _, record) in listed {
            outputs.push(output_from_record(&record)?);
        }
        Ok(outputs)
    }

    /// Mirrors the vendor `mark_thread_memory_mode_polluted`: flips the
    /// thread memory mode to `polluted` and enqueues global consolidation
    /// when the thread output participated in the last phase-2 baseline. The
    /// vendor keeps all three modes in the thread row; this seam carries the
    /// polluted marker as thread-record metadata because
    /// `ThreadMetadataPatch` has no memory-mode field. Marking an
    /// already-polluted thread is a no-op. The consolidation enqueue runs
    /// under the already-held operation lock, so it uses the lock-free inner
    /// variant; the lock is not reentrant.
    pub async fn mark_thread_memory_mode_polluted(&self, thread_id: ThreadId) -> Result<bool> {
        let _guard = self.operation_lock.lock().await;
        let Some(mut record) = self.read_thread_record(thread_id).await? else {
            return Ok(false);
        };
        if record.metadata.get("memory_mode").and_then(Value::as_str) == Some("polluted") {
            return Ok(false);
        }
        let selected = self.read_output(thread_id).await?.is_some_and(|output| {
            output
                .metadata
                .get("selected_for_phase2")
                .and_then(Value::as_bool)
                == Some(true)
        });
        record
            .metadata
            .insert("memory_mode".to_owned(), json!("polluted"));
        self.apply(vec![mutation(&self.scope(), "node", "REPLACE", record)])
            .await?;
        if selected {
            self.enqueue_global_consolidation_inner(Utc::now().timestamp())
                .await?;
        }
        Ok(true)
    }

    /// Mirrors the vendor `clear_memory_data`: tombstones every stage-1
    /// output and both memory job pipelines (stage-1 rows and the global
    /// phase-2 singleton) in one batch. Thread records and history survive
    /// because memory state is not thread state. Idempotent.
    pub async fn clear_memory_data(&self) -> Result<()> {
        let _guard = self.operation_lock.lock().await;
        let records = read_records(self.store.as_ref(), &self.scope(), NODES_TABLE, None).await?;
        let mut mutations = Vec::new();
        for mut record in records {
            let kind = record
                .metadata
                .get("codex_kind")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if is_tombstoned(&record) || (kind != JOB_RECORD_KIND && kind != OUTPUT_RECORD_KIND) {
                continue;
            }
            record
                .metadata
                .insert("lifecycle_status".to_owned(), json!("tombstoned"));
            mutations.push(mutation(&self.scope(), "node", "TOMBSTONE", record));
        }
        if mutations.is_empty() {
            return Ok(());
        }
        self.apply(mutations).await
    }

    async fn thread_records_by_id(&self) -> Result<HashMap<String, GraphRecord>> {
        let mut threads: HashMap<String, GraphRecord> = HashMap::new();
        for record in self.thread_candidate_records().await? {
            if let Some(thread_key) = string_field(&record, "thread_id") {
                threads.insert(thread_key, record);
            }
        }
        Ok(threads)
    }

    async fn read_thread_record(&self, thread_id: ThreadId) -> Result<Option<GraphRecord>> {
        let records = read_records(
            self.store.as_ref(),
            &self.scope(),
            NODES_TABLE,
            Some(vec![crate::thread_store::thread_record_id(thread_id)]),
        )
        .await?;
        Ok(records.into_iter().find(|record| !is_tombstoned(record)))
    }

    async fn thread_candidate_records(&self) -> Result<Vec<GraphRecord>> {
        Ok(
            read_records(self.store.as_ref(), &self.scope(), NODES_TABLE, None)
                .await?
                .into_iter()
                .filter(|record| {
                    !is_tombstoned(record)
                        && record.metadata.get("codex_kind").and_then(Value::as_str)
                            == Some(crate::thread_store::THREAD_KIND)
                })
                .collect(),
        )
    }

    async fn stage1_source_needs_update(
        &self,
        thread_id: ThreadId,
        source_updated_at: i64,
    ) -> Result<bool> {
        if let Some(output) = self.read_output(thread_id).await?
            && output_from_record(&output)?.source_updated_at >= source_updated_at
        {
            return Ok(false);
        }
        if let Some(job) = self.read_job(thread_id).await? {
            let job = job_from_record(&job);
            if job
                .last_success_watermark
                .is_some_and(|watermark| watermark >= source_updated_at)
            {
                return Ok(false);
            }
        }
        Ok(true)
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
        usage_count: record
            .metadata
            .get("usage_count")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        last_usage: integer_field(record, "last_usage"),
    })
}

struct StartupCandidate {
    thread_id: ThreadId,
    updated_at_ms: i64,
    source_updated_at: i64,
}

struct RankedStage1Output {
    usage_count: i64,
    recency: i64,
    source_updated_at: i64,
    thread_key: String,
    record: GraphRecord,
}

fn session_source_label(source: &SessionSource) -> Option<String> {
    match source {
        SessionSource::Cli => Some("cli".to_owned()),
        SessionSource::VSCode => Some("vscode".to_owned()),
        SessionSource::Exec => Some("exec".to_owned()),
        SessionSource::Mcp => Some("mcp".to_owned()),
        SessionSource::Custom(value) => Some(value.clone()),
        SessionSource::Internal(_) | SessionSource::SubAgent(_) | SessionSource::Unknown => None,
    }
}

fn thread_memory_enabled_from_record(record: &GraphRecord) -> bool {
    if record.metadata.get("memory_mode").and_then(Value::as_str) == Some("polluted") {
        return false;
    }
    let Some(document) = record.document.as_deref() else {
        return false;
    };
    let Ok(parsed) = serde_json::from_str::<Value>(document) else {
        return false;
    };
    match parsed.pointer("/metadata/memory_mode") {
        None => true,
        Some(mode) => mode.as_str() == Some("enabled"),
    }
}

fn stage1_output_has_content(record: &GraphRecord) -> bool {
    ["raw_memory", "rollout_summary"].iter().any(|key| {
        record
            .metadata
            .get(*key)
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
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
        self.enqueue_global_consolidation_inner(input_watermark)
            .await
    }

    async fn enqueue_global_consolidation_inner(&self, input_watermark: i64) -> Result<()> {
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
