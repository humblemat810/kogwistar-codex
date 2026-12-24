mod common;

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use codex_protocol::ThreadId;
use codex_protocol::protocol::{SessionSource, ThreadMemoryMode};
use codex_state::{Phase2JobClaimOutcome, Stage1JobClaimOutcome};
use codex_thread_store::{ArchiveThreadParams, ReadThreadParams, ThreadStore};
use kogwistar_codex::{
    KogwistarMemoryJobs, KogwistarThreadStore, Stage1JobRecord, Stage1StartupClaimParams,
};
use kogwistar_store::{
    GraphMutation, GraphMutationStore, GraphProjectionPageRead, GraphProjectionRead, GraphRecord,
    GraphScope, MetadataFilter,
};
use kogwistar_store_memory::InMemoryStore;
use serde_json::{Value, json};
use uuid::Uuid;

use common::{backend, create_thread_params, thread_id};

async fn claim_token(
    jobs: &KogwistarMemoryJobs<InMemoryStore>,
    thread: ThreadId,
    worker: ThreadId,
    source_updated_at: i64,
    lease_seconds: i64,
    max_running_jobs: usize,
) -> String {
    match jobs
        .try_claim_stage1_job(
            thread,
            worker,
            source_updated_at,
            lease_seconds,
            max_running_jobs,
        )
        .await
        .unwrap()
    {
        Stage1JobClaimOutcome::Claimed { ownership_token } => ownership_token,
        other => panic!("expected Claimed, got {other:?}"),
    }
}

async fn job_record(
    jobs: &KogwistarMemoryJobs<InMemoryStore>,
    thread: ThreadId,
) -> Stage1JobRecord {
    jobs.get_stage1_job(thread)
        .await
        .unwrap()
        .expect("job record must exist")
}

const PHASE2_RECORD_ID: &str = "codex.memory.job:memory_consolidate_global:global";

fn workspace_scope() -> GraphScope {
    GraphScope {
        namespace: "codex".to_owned(),
        workspace_id: Some("workspace-a".to_owned()),
        graph_space: Some("codex".to_owned()),
    }
}

async fn read_node_record(store: &Arc<InMemoryStore>, id: &str) -> GraphRecord {
    let page = store
        .graph_projection_page(GraphProjectionPageRead {
            read: GraphProjectionRead {
                scope: workspace_scope(),
                table: "gke_nodes".to_owned(),
                ids: Some(vec![id.to_owned()]),
                metadata: MetadataFilter::default(),
                limit: 1,
            },
            after_id: None,
        })
        .await
        .unwrap();
    page.into_iter().next().expect("record must exist")
}

fn replace_mutation(record: GraphRecord) -> GraphMutation {
    GraphMutation {
        scope: workspace_scope(),
        table: "gke_nodes".to_owned(),
        entity_kind: "node".to_owned(),
        event_id: Uuid::new_v4().to_string(),
        op: "REPLACE".to_owned(),
        payload: json!({
            "id": record.id,
            "document": record.document,
            "metadata": record.metadata,
        }),
        embedding_dim: record.embedding.as_ref().map_or(0, Vec::len),
        record,
    }
}

async fn phase2_claim(jobs: &KogwistarMemoryJobs<InMemoryStore>, worker: ThreadId) -> String {
    match jobs
        .try_claim_global_phase2_job(worker, 3600)
        .await
        .unwrap()
    {
        Phase2JobClaimOutcome::Claimed {
            ownership_token, ..
        } => ownership_token,
        other => panic!("expected Claimed, got {other:?}"),
    }
}

async fn phase2_output_selected(store: &Arc<InMemoryStore>, thread: ThreadId, source: i64) -> bool {
    let record = read_node_record(store, &format!("codex.memory.stage1_output:{thread}")).await;
    record
        .metadata
        .get("selected_for_phase2")
        .and_then(Value::as_bool)
        == Some(true)
        && record
            .metadata
            .get("selected_for_phase2_source_updated_at")
            .and_then(Value::as_i64)
            == Some(source)
}

/// Mirrors the vendor SQL-level tests by manipulating the persisted record
/// directly when the public surface intentionally gates re-claims.
async fn force_phase2_finished_at(store: &Arc<InMemoryStore>, finished_at: i64) {
    let mut record = read_node_record(store, PHASE2_RECORD_ID).await;
    record
        .metadata
        .insert("finished_at".to_owned(), json!(finished_at));
    record.metadata.remove("last_error");
    store
        .apply_graph_mutations_atomic(vec![replace_mutation(record)])
        .await
        .unwrap();
}

async fn force_phase2_running_unowned(store: &Arc<InMemoryStore>) {
    let mut record = read_node_record(store, PHASE2_RECORD_ID).await;
    record
        .metadata
        .insert("status".to_owned(), json!("running"));
    record.metadata.remove("ownership_token");
    record
        .metadata
        .insert("lease_until".to_owned(), json!(Utc::now().timestamp() - 10));
    record.metadata.remove("retry_at");
    store
        .apply_graph_mutations_atomic(vec![replace_mutation(record)])
        .await
        .unwrap();
}

async fn force_phase2_retry_available(store: &Arc<InMemoryStore>) {
    let mut record = read_node_record(store, PHASE2_RECORD_ID).await;
    record.metadata.remove("retry_at");
    store
        .apply_graph_mutations_atomic(vec![replace_mutation(record)])
        .await
        .unwrap();
}

async fn rewind_thread_updated_at(
    store: &Arc<InMemoryStore>,
    thread: ThreadId,
    updated_at: DateTime<Utc>,
) {
    let mut record = read_node_record(store, &format!("codex.thread:{thread}")).await;
    record
        .metadata
        .insert("updated_at".to_owned(), json!(updated_at.to_rfc3339()));
    store
        .apply_graph_mutations_atomic(vec![replace_mutation(record)])
        .await
        .unwrap();
}

#[tokio::test]
async fn memory_stage1_claim_respects_freshness_lease_backoff_and_retry_budget() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let thread = thread_id(960);
    let backoff_thread = thread_id(963);
    let worker_a = thread_id(961);
    let worker_b = thread_id(962);

    // A fresh claim with a long lease blocks other workers.
    let token = claim_token(&jobs, thread, worker_a, 100, 3600, 4).await;
    assert!(matches!(
        jobs.try_claim_stage1_job(thread, worker_b, 100, 3600, 4)
            .await
            .unwrap(),
        Stage1JobClaimOutcome::SkippedRunning
    ));

    // Failure records the reason, clears the lease, and spends one retry.
    assert!(
        jobs.mark_stage1_job_failed(thread, &token, "extract boom", 0)
            .await
            .unwrap()
    );
    let job = jobs.get_stage1_job(thread).await.unwrap().unwrap();
    assert_eq!(job.status, "error");
    assert_eq!(job.retry_remaining, 2);
    assert_eq!(job.last_error.as_deref(), Some("extract boom"));
    assert!(job.lease_until.is_none());
    assert!(job.retry_at.is_some());

    // Zero-delay failures exhaust the retry budget.
    let token = claim_token(&jobs, thread, worker_a, 100, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_failed(thread, &token, "boom", 0)
            .await
            .unwrap()
    );
    let token = claim_token(&jobs, thread, worker_a, 100, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_failed(thread, &token, "boom", 0)
            .await
            .unwrap()
    );
    assert_eq!(
        jobs.try_claim_stage1_job(thread, worker_a, 100, 3600, 4)
            .await
            .unwrap(),
        Stage1JobClaimOutcome::SkippedRetryExhausted
    );

    // Advanced input bypasses exhaustion and resets the retry budget.
    let token = claim_token(&jobs, thread, worker_a, 101, 3600, 4).await;
    let job = jobs.get_stage1_job(thread).await.unwrap().unwrap();
    assert_eq!(job.retry_remaining, 3);
    assert_eq!(job.input_watermark, Some(101));

    // A future retry_at blocks retries until the backoff elapses or input advances.
    assert!(
        jobs.mark_stage1_job_failed(thread, &token, "boom", 3600)
            .await
            .unwrap()
    );
    assert!(matches!(
        jobs.try_claim_stage1_job(thread, worker_a, 101, 3600, 4)
            .await
            .unwrap(),
        Stage1JobClaimOutcome::SkippedRetryBackoff
    ));
    let backoff_token = claim_token(&jobs, backoff_thread, worker_a, 200, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_failed(backoff_thread, &backoff_token, "boom", 3600)
            .await
            .unwrap()
    );
    assert!(matches!(
        jobs.try_claim_stage1_job(backoff_thread, worker_a, 200, 3600, 4)
            .await
            .unwrap(),
        Stage1JobClaimOutcome::SkippedRetryBackoff
    ));

    // Advanced input bypasses the backoff and a later success closes the job.
    let token = claim_token(&jobs, thread, worker_a, 102, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded(thread, &token, 102, "raw memory", "summary", None)
            .await
            .unwrap()
    );
    let job = jobs.get_stage1_job(thread).await.unwrap().unwrap();
    assert_eq!(job.status, "done");
    assert_eq!(job.last_success_watermark, Some(102));

    // Up-to-date outputs and success watermarks skip the job entirely.
    assert_eq!(
        jobs.try_claim_stage1_job(thread, worker_a, 102, 3600, 4)
            .await
            .unwrap(),
        Stage1JobClaimOutcome::SkippedUpToDate
    );
    assert_eq!(
        jobs.try_claim_stage1_job(thread, worker_a, 100, 3600, 4)
            .await
            .unwrap(),
        Stage1JobClaimOutcome::SkippedUpToDate
    );
    let output = jobs
        .get_stage1_output(thread)
        .await
        .unwrap()
        .expect("output must exist");
    assert_eq!(output.source_updated_at, 102);
    assert_eq!(output.raw_memory, "raw memory");
    assert_eq!(output.rollout_summary, "summary");
    assert_eq!(output.rollout_slug, None);
}

#[tokio::test]
async fn memory_stage1_success_and_no_output_update_jobs_and_outputs_atomically() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let thread = thread_id(970);
    let other = thread_id(971);
    let worker = thread_id(972);

    let token = claim_token(&jobs, thread, worker, 100, 3600, 4).await;
    // A wrong ownership token changes nothing.
    assert!(
        !jobs
            .mark_stage1_job_succeeded(thread, "wrong", 100, "raw", "summary", None)
            .await
            .unwrap()
    );
    let job = job_record(&jobs, thread).await;
    assert_eq!(job.status, "running");
    assert_eq!(job.ownership_token.as_deref(), Some(token.as_str()));

    // Success completes the job and persists the output atomically.
    assert!(
        jobs.mark_stage1_job_succeeded(thread, &token, 100, "raw", "summary", Some("slug"))
            .await
            .unwrap()
    );
    let job = job_record(&jobs, thread).await;
    assert_eq!(job.status, "done");
    assert_eq!(job.last_success_watermark, job.input_watermark);
    assert_eq!(job.last_success_watermark, Some(100));
    assert!(job.lease_until.is_none());
    assert!(job.finished_at.is_some());
    assert!(job.last_error.is_none());
    let output = jobs
        .get_stage1_output(thread)
        .await
        .unwrap()
        .expect("output must exist");
    assert_eq!(output.source_updated_at, 100);
    assert_eq!(output.raw_memory, "raw");
    assert_eq!(output.rollout_summary, "summary");
    assert_eq!(output.rollout_slug.as_deref(), Some("slug"));

    // A stale success cannot regress a newer output.
    let token = claim_token(&jobs, thread, worker, 200, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded(thread, &token, 50, "stale", "stale", None)
            .await
            .unwrap()
    );
    let output = jobs
        .get_stage1_output(thread)
        .await
        .unwrap()
        .expect("output must exist");
    assert_eq!(output.source_updated_at, 100);

    // No-output success deletes the existing output.
    let token = claim_token(&jobs, thread, worker, 300, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded_no_output(thread, &token)
            .await
            .unwrap()
    );
    assert!(jobs.get_stage1_output(thread).await.unwrap().is_none());
    let job = jobs.get_stage1_job(thread).await.unwrap().unwrap();
    assert_eq!(job.status, "done");
    assert_eq!(job.last_success_watermark, Some(300));

    // No-output success on a thread without output still succeeds, and
    // ownership stays enforced.
    let token = claim_token(&jobs, other, worker, 400, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded_no_output(other, &token)
            .await
            .unwrap()
    );
    assert!(
        !jobs
            .mark_stage1_job_succeeded_no_output(other, "wrong")
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn memory_stage1_running_cap_and_workspace_isolation() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let other_workspace = KogwistarMemoryJobs::new(backend.clone(), "workspace-b");
    let isolated_workspace = KogwistarMemoryJobs::new(backend.clone(), "workspace-c");
    let first = thread_id(981);
    let second = thread_id(982);
    let third = thread_id(983);
    let zero_lease = thread_id(986);
    let later = thread_id(987);
    let blocked = thread_id(988);
    let worker = thread_id(984);

    // The cap counts fresh leases across distinct job keys.
    let token = claim_token(&jobs, first, worker, 100, 3600, 1).await;
    assert!(matches!(
        jobs.try_claim_stage1_job(second, worker, 100, 3600, 1)
            .await
            .unwrap(),
        Stage1JobClaimOutcome::SkippedRunning
    ));
    claim_token(&jobs, second, worker, 100, 3600, 2).await;

    // Failing a job releases its running slot.
    assert!(
        jobs.mark_stage1_job_failed(first, &token, "boom", 0)
            .await
            .unwrap()
    );
    claim_token(&jobs, third, worker, 100, 3600, 2).await;

    // Zero-second leases are never fresh and consume no slot.
    claim_token(&other_workspace, zero_lease, worker, 100, 0, 1).await;
    claim_token(&other_workspace, later, worker, 100, 3600, 1).await;
    assert!(matches!(
        other_workspace
            .try_claim_stage1_job(blocked, worker, 100, 3600, 1)
            .await
            .unwrap(),
        Stage1JobClaimOutcome::SkippedRunning
    ));

    // Workspace isolation: the same thread ID claims independently elsewhere.
    claim_token(&isolated_workspace, first, worker, 100, 3600, 1).await;
    let job = isolated_workspace
        .get_stage1_job(first)
        .await
        .unwrap()
        .expect("isolated workspace must have its own job record");
    assert_eq!(job.status, "running");
}

#[tokio::test]
async fn memory_phase2_claim_singleton_enforces_lease_backoff_and_cooldown() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let worker = thread_id(990);

    // A fresh claim creates the singleton with a zero input watermark.
    let token = match jobs
        .try_claim_global_phase2_job(worker, 3600)
        .await
        .unwrap()
    {
        Phase2JobClaimOutcome::Claimed {
            ownership_token,
            input_watermark,
        } => {
            assert_eq!(input_watermark, 0);
            ownership_token
        }
        other => panic!("expected Claimed, got {other:?}"),
    };
    // A fresh lease blocks other workers.
    assert!(matches!(
        jobs.try_claim_global_phase2_job(worker, 3600)
            .await
            .unwrap(),
        Phase2JobClaimOutcome::SkippedRunning
    ));
    // Heartbeat is ownership-guarded and extends the lease.
    assert!(!jobs.heartbeat_global_phase2_job("wrong", 60).await.unwrap());
    assert!(jobs.heartbeat_global_phase2_job(&token, 60).await.unwrap());
    let job = jobs
        .get_phase2_job()
        .await
        .unwrap()
        .expect("singleton must exist");
    assert_eq!(job.status, "running");
    assert!(job.lease_until.is_some());

    // Failure schedules backoff, and backoff blocks the claim.
    assert!(
        jobs.mark_global_phase2_job_failed(&token, "boom", 3600)
            .await
            .unwrap()
    );
    let job = jobs.get_phase2_job().await.unwrap().unwrap();
    assert_eq!(job.retry_remaining, 2);
    assert!(matches!(
        jobs.try_claim_global_phase2_job(worker, 3600)
            .await
            .unwrap(),
        Phase2JobClaimOutcome::SkippedRetryUnavailable
    ));
    force_phase2_retry_available(&backend).await;

    // A zero-delay failure clears backoff; a recent clean success starts the
    // six-hour cooldown.
    let token = phase2_claim(&jobs, worker).await;
    assert!(
        jobs.mark_global_phase2_job_failed(&token, "boom", 0)
            .await
            .unwrap()
    );
    let token = phase2_claim(&jobs, worker).await;
    assert!(
        jobs.mark_global_phase2_job_succeeded(&token, 50, &[])
            .await
            .unwrap()
    );
    assert!(matches!(
        jobs.try_claim_global_phase2_job(worker, 3600)
            .await
            .unwrap(),
        Phase2JobClaimOutcome::SkippedCooldown
    ));
}

#[tokio::test]
async fn memory_phase2_success_advances_watermark_and_rewrites_selection_flags() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let worker = thread_id(995);
    let thread_a = thread_id(991);
    let thread_b = thread_id(992);

    // Produce two stage-1 outputs.
    for (thread, source) in [(thread_a, 10_i64), (thread_b, 20)] {
        let token = claim_token(&jobs, thread, worker, source, 3600, 4).await;
        assert!(
            jobs.mark_stage1_job_succeeded(thread, &token, source, "raw", "summary", None)
                .await
                .unwrap()
        );
    }

    // Enqueue records bookkeeping: newer watermarks are adopted, older ones
    // advance by one, and running jobs stay running.
    jobs.enqueue_global_consolidation(10).await.unwrap();
    let job = jobs
        .get_phase2_job()
        .await
        .unwrap()
        .expect("enqueue must create the singleton");
    assert_eq!(job.status, "pending");
    assert_eq!(job.input_watermark, Some(10));
    jobs.enqueue_global_consolidation(5).await.unwrap();
    let job = jobs.get_phase2_job().await.unwrap().unwrap();
    assert_eq!(job.input_watermark, Some(11));

    let token = match jobs
        .try_claim_global_phase2_job(worker, 3600)
        .await
        .unwrap()
    {
        Phase2JobClaimOutcome::Claimed {
            ownership_token,
            input_watermark,
        } => {
            assert_eq!(input_watermark, 11);
            ownership_token
        }
        other => panic!("expected Claimed, got {other:?}"),
    };
    // Enqueue while running keeps the job running and advances the watermark.
    jobs.enqueue_global_consolidation(500).await.unwrap();
    let job = jobs.get_phase2_job().await.unwrap().unwrap();
    assert_eq!(job.status, "running");
    assert_eq!(job.input_watermark, Some(500));
    assert!(matches!(
        jobs.try_claim_global_phase2_job(worker, 3600)
            .await
            .unwrap(),
        Phase2JobClaimOutcome::SkippedRunning
    ));

    // Success completes the job and rewrites the selection flags.
    assert!(
        jobs.mark_global_phase2_job_succeeded(&token, 100, &[(thread_a, 10)])
            .await
            .unwrap()
    );
    let job = jobs.get_phase2_job().await.unwrap().unwrap();
    assert_eq!(job.status, "done");
    assert_eq!(job.last_success_watermark, Some(100));
    assert!(phase2_output_selected(&backend, thread_a, 10).await);
    assert!(!phase2_output_selected(&backend, thread_b, 20).await);
    assert!(matches!(
        jobs.try_claim_global_phase2_job(worker, 3600)
            .await
            .unwrap(),
        Phase2JobClaimOutcome::SkippedCooldown
    ));

    // A stale finish time re-enables claiming, and a lower completed
    // watermark never regresses last_success_watermark.
    force_phase2_finished_at(&backend, Utc::now().timestamp() - 7 * 3600).await;
    let token = phase2_claim(&jobs, worker).await;
    assert!(
        jobs.mark_global_phase2_job_succeeded(&token, 50, &[(thread_b, 20)])
            .await
            .unwrap()
    );
    let job = jobs.get_phase2_job().await.unwrap().unwrap();
    assert_eq!(job.last_success_watermark, Some(100));
    assert!(phase2_output_selected(&backend, thread_b, 20).await);
    assert!(!phase2_output_selected(&backend, thread_a, 10).await);
}

#[tokio::test]
async fn memory_phase2_failure_paths_floor_retries_and_recover_unowned_rows() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let worker = thread_id(996);

    // Ownership guards stay enforced while the job runs.
    let token = phase2_claim(&jobs, worker).await;
    assert!(
        !jobs
            .mark_global_phase2_job_failed("wrong", "boom", 0)
            .await
            .unwrap()
    );
    assert!(!jobs.heartbeat_global_phase2_job("wrong", 60).await.unwrap());

    // Failures spend retries down to a zero floor.
    assert!(
        jobs.mark_global_phase2_job_failed(&token, "boom", 0)
            .await
            .unwrap()
    );
    let job = jobs.get_phase2_job().await.unwrap().unwrap();
    assert_eq!(job.retry_remaining, 2);
    let token = phase2_claim(&jobs, worker).await;
    assert!(
        jobs.mark_global_phase2_job_failed(&token, "boom", 0)
            .await
            .unwrap()
    );
    let token = phase2_claim(&jobs, worker).await;
    assert!(
        jobs.mark_global_phase2_job_failed(&token, "boom", 0)
            .await
            .unwrap()
    );
    let job = jobs.get_phase2_job().await.unwrap().unwrap();
    assert_eq!(job.retry_remaining, 0);
    // Phase-2 claims ignore the exhausted budget, unlike stage 1.
    let token = phase2_claim(&jobs, worker).await;
    assert!(
        jobs.mark_global_phase2_job_failed(&token, "boom", 0)
            .await
            .unwrap()
    );
    let job = jobs.get_phase2_job().await.unwrap().unwrap();
    assert_eq!(
        job.retry_remaining, 0,
        "the retry floor never goes negative"
    );

    // An unowned stuck running row is recoverable via the unowned fallback.
    force_phase2_running_unowned(&backend).await;
    assert!(
        jobs.mark_global_phase2_job_failed_if_unowned("recovery", "stuck", 0)
            .await
            .unwrap()
    );
    let job = jobs.get_phase2_job().await.unwrap().unwrap();
    assert_eq!(job.status, "error");
    assert_eq!(job.last_error.as_deref(), Some("stuck"));

    // The owned path still rejects a token that does not match.
    let token = phase2_claim(&jobs, worker).await;
    assert!(
        !jobs
            .mark_global_phase2_job_failed_if_unowned("other", "x", 0)
            .await
            .unwrap()
    );
    assert!(
        jobs.mark_global_phase2_job_failed_if_unowned(&token, "owned", 0)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn memory_startup_claim_scans_idle_enabled_threads_and_respects_caps() {
    let allowed = vec!["exec".to_owned()];

    // scan_limit bounds the candidate scan before any staleness probe.
    let scan_backend = backend();
    let jobs = KogwistarMemoryJobs::new(scan_backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(scan_backend.clone(), "workspace-a");
    let current = thread_id(900);
    let oldest = thread_id(901);
    let middle = thread_id(902);
    let newest = thread_id(903);
    for (thread, age_hours) in [(oldest, 5_i64), (middle, 4), (newest, 3)] {
        threads
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
        rewind_thread_updated_at(
            &scan_backend,
            thread,
            Utc::now() - Duration::hours(age_hours),
        )
        .await;
    }
    threads
        .create_thread(create_thread_params(current))
        .await
        .unwrap();
    let claims = jobs
        .claim_stage1_jobs_for_startup(
            current,
            Stage1StartupClaimParams {
                scan_limit: 2,
                max_claimed: 5,
                max_age_days: 30,
                min_rollout_idle_hours: 2,
                allowed_sources: &allowed,
                lease_seconds: 3600,
            },
        )
        .await
        .unwrap();
    assert_eq!(claims.len(), 2);
    assert_eq!(claims[0].thread_id, newest);
    assert_eq!(claims[1].thread_id, middle);
    assert!(claims.iter().all(|claim| !claim.ownership_token.is_empty()));

    // Zero caps short-circuit to empty results.
    for (scan_limit, max_claimed) in [(0, 5), (5, 0)] {
        assert!(
            jobs.claim_stage1_jobs_for_startup(
                current,
                Stage1StartupClaimParams {
                    scan_limit,
                    max_claimed,
                    max_age_days: 30,
                    min_rollout_idle_hours: 2,
                    allowed_sources: &allowed,
                    lease_seconds: 3600,
                },
            )
            .await
            .unwrap()
            .is_empty()
        );
    }

    // max_claimed bounds the returned claims, newest first.
    let cap_backend = backend();
    let jobs = KogwistarMemoryJobs::new(cap_backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(cap_backend.clone(), "workspace-a");
    let current = thread_id(904);
    let oldest = thread_id(905);
    let middle = thread_id(906);
    let newest = thread_id(907);
    for (thread, age_hours) in [(oldest, 5_i64), (middle, 4), (newest, 3)] {
        threads
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
        rewind_thread_updated_at(
            &cap_backend,
            thread,
            Utc::now() - Duration::hours(age_hours),
        )
        .await;
    }
    threads
        .create_thread(create_thread_params(current))
        .await
        .unwrap();
    let claims = jobs
        .claim_stage1_jobs_for_startup(
            current,
            Stage1StartupClaimParams {
                scan_limit: 5,
                max_claimed: 2,
                max_age_days: 30,
                min_rollout_idle_hours: 2,
                allowed_sources: &allowed,
                lease_seconds: 3600,
            },
        )
        .await
        .unwrap();
    assert_eq!(claims.len(), 2);
    assert_eq!(claims[0].thread_id, newest);
    assert_eq!(claims[1].thread_id, middle);

    // The filter matrix: idle window, memory mode, sources, archive state,
    // current-thread exclusion, up-to-date outputs, and fresh foreign leases.
    let matrix_backend = backend();
    let jobs = KogwistarMemoryJobs::new(matrix_backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(matrix_backend.clone(), "workspace-a");
    let current = thread_id(910);
    let idle_new = thread_id(911);
    let idle_old = thread_id(912);
    let too_recent = thread_id(913);
    let too_old = thread_id(914);
    let archived = thread_id(915);
    let disabled = thread_id(916);
    let wrong_source = thread_id(917);
    let blocked = thread_id(918);
    let running = thread_id(919);
    let other_worker = thread_id(920);

    let now = Utc::now();
    let three_hours_ago = now - Duration::hours(3);
    let five_hours_ago = now - Duration::hours(5);
    let five_hours_ago_secs = five_hours_ago.timestamp();

    let mut disabled_params = create_thread_params(disabled);
    disabled_params.metadata.memory_mode = ThreadMemoryMode::Disabled;
    threads.create_thread(disabled_params).await.unwrap();
    let mut cli_params = create_thread_params(wrong_source);
    cli_params.source = SessionSource::Cli;
    threads.create_thread(cli_params).await.unwrap();
    for thread in [
        current, idle_new, idle_old, too_recent, too_old, archived, blocked, running,
    ] {
        threads
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
    }
    threads
        .archive_thread(ArchiveThreadParams {
            thread_id: archived,
        })
        .await
        .unwrap();
    rewind_thread_updated_at(&matrix_backend, idle_new, three_hours_ago).await;
    rewind_thread_updated_at(&matrix_backend, idle_old, five_hours_ago).await;
    rewind_thread_updated_at(&matrix_backend, too_old, now - Duration::days(40)).await;
    rewind_thread_updated_at(&matrix_backend, archived, five_hours_ago).await;
    rewind_thread_updated_at(&matrix_backend, disabled, five_hours_ago).await;
    rewind_thread_updated_at(&matrix_backend, wrong_source, five_hours_ago).await;
    rewind_thread_updated_at(&matrix_backend, blocked, five_hours_ago).await;
    rewind_thread_updated_at(&matrix_backend, running, five_hours_ago).await;

    // The blocked thread carries an up-to-date output at its current source.
    let blocked_token =
        claim_token(&jobs, blocked, other_worker, five_hours_ago_secs, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded(
            blocked,
            &blocked_token,
            five_hours_ago_secs,
            "raw",
            "summary",
            None
        )
        .await
        .unwrap()
    );
    // The running thread holds a fresh lease owned by another worker.
    claim_token(&jobs, running, other_worker, five_hours_ago_secs, 3600, 4).await;

    let claims = jobs
        .claim_stage1_jobs_for_startup(
            current,
            Stage1StartupClaimParams {
                scan_limit: 10,
                max_claimed: 5,
                max_age_days: 30,
                min_rollout_idle_hours: 2,
                allowed_sources: &allowed,
                lease_seconds: 3600,
            },
        )
        .await
        .unwrap();
    assert_eq!(claims.len(), 2);
    assert_eq!(claims[0].thread_id, idle_new);
    assert_eq!(claims[0].source_updated_at, three_hours_ago.timestamp());
    assert_eq!(claims[1].thread_id, idle_old);
    assert_eq!(claims[1].source_updated_at, five_hours_ago_secs);
    for claim in &claims {
        let job = jobs
            .get_stage1_job(claim.thread_id)
            .await
            .unwrap()
            .expect("claimed job must exist");
        assert_eq!(job.status, "running");
        assert_eq!(job.worker_id, Some(current.to_string()));
        assert_eq!(
            job.ownership_token.as_deref(),
            Some(claim.ownership_token.as_str())
        );
    }

    // The blocked thread keeps its done job and the foreign lease is intact.
    assert_eq!(job_record(&jobs, blocked).await.status, "done");
    assert_eq!(
        job_record(&jobs, running).await.worker_id,
        Some(other_worker.to_string())
    );
}

#[tokio::test]
async fn memory_stage1_usage_records_bump_usage_count_and_last_usage() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let thread = thread_id(930);
    let missing = thread_id(931);
    let worker = thread_id(932);

    let token = claim_token(&jobs, thread, worker, 100, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded(thread, &token, 100, "raw", "summary", None)
            .await
            .unwrap()
    );

    // Empty input and missing outputs are no-ops.
    assert_eq!(jobs.record_stage1_output_usage(&[]).await.unwrap(), 0);
    assert_eq!(
        jobs.record_stage1_output_usage(&[missing]).await.unwrap(),
        0
    );

    // A recorded citation bumps the count and stamps the last usage.
    let before = Utc::now().timestamp();
    assert_eq!(jobs.record_stage1_output_usage(&[thread]).await.unwrap(), 1);
    let output = jobs
        .get_stage1_output(thread)
        .await
        .unwrap()
        .expect("output must exist");
    assert_eq!(output.usage_count, 1);
    let first_usage = output.last_usage.expect("last_usage must be set");
    assert!(first_usage >= before);
    assert!(first_usage <= Utc::now().timestamp());

    // Duplicate ids in one call accumulate, mirroring repeated SQL updates.
    assert_eq!(
        jobs.record_stage1_output_usage(&[thread, thread])
            .await
            .unwrap(),
        2
    );
    let output = jobs
        .get_stage1_output(thread)
        .await
        .unwrap()
        .expect("output must exist");
    assert_eq!(output.usage_count, 3);
    assert!(output.last_usage.is_some_and(|last| last >= first_usage));

    // Re-extraction replaces content but preserves the usage columns.
    let token = claim_token(&jobs, thread, worker, 200, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded(thread, &token, 200, "raw v2", "summary v2", Some("slug"))
            .await
            .unwrap()
    );
    let output = jobs
        .get_stage1_output(thread)
        .await
        .unwrap()
        .expect("output must exist");
    assert_eq!(output.source_updated_at, 200);
    assert_eq!(output.raw_memory, "raw v2");
    assert_eq!(output.rollout_summary, "summary v2");
    assert_eq!(output.rollout_slug.as_deref(), Some("slug"));
    assert_eq!(output.usage_count, 3);
    assert_eq!(output.last_usage, Some(first_usage));

    // The phase-2 selection baseline also survives a re-extraction.
    let output_id = format!("codex.memory.stage1_output:{thread}");
    let mut record = read_node_record(&backend, &output_id).await;
    record
        .metadata
        .insert("selected_for_phase2".to_owned(), json!(true));
    record.metadata.insert(
        "selected_for_phase2_source_updated_at".to_owned(),
        json!(200),
    );
    backend
        .apply_graph_mutations_atomic(vec![replace_mutation(record)])
        .await
        .unwrap();
    let token = claim_token(&jobs, thread, worker, 300, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded(thread, &token, 300, "raw v3", "summary v3", None)
            .await
            .unwrap()
    );
    let record = read_node_record(&backend, &output_id).await;
    assert_eq!(
        record
            .metadata
            .get("selected_for_phase2")
            .and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(
        record
            .metadata
            .get("selected_for_phase2_source_updated_at")
            .and_then(Value::as_i64),
        Some(200)
    );
    let output = jobs
        .get_stage1_output(thread)
        .await
        .unwrap()
        .expect("output must exist");
    assert_eq!(output.usage_count, 3);
    assert_eq!(output.last_usage, Some(first_usage));
}

#[tokio::test]
async fn memory_retention_pruning_preserves_selected_rows_and_respects_limit() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let worker = thread_id(950);
    let now = Utc::now().timestamp();
    let stale = now - 40 * 86_400;
    let tie = thread_id(938);
    let stale_a = thread_id(939);
    let stale_b = thread_id(941);
    let selected = thread_id(942);
    let fresh_used = thread_id(943);
    let fresh_unused = thread_id(944);

    async fn seed_output(
        jobs: &KogwistarMemoryJobs<InMemoryStore>,
        thread: ThreadId,
        worker: ThreadId,
        source: i64,
    ) {
        let token = claim_token(jobs, thread, worker, source, 3600, 4).await;
        assert!(
            jobs.mark_stage1_job_succeeded(thread, &token, source, "raw", "summary", None)
                .await
                .unwrap()
        );
    }
    seed_output(&jobs, tie, worker, stale).await;
    seed_output(&jobs, stale_a, worker, stale).await;
    seed_output(&jobs, stale_b, worker, stale).await;
    seed_output(&jobs, selected, worker, stale).await;
    seed_output(&jobs, fresh_used, worker, now - 86_400).await;
    seed_output(&jobs, fresh_unused, worker, now - 86_400).await;

    // stale_b was cited once but is now older than the retention window.
    let mut record =
        read_node_record(&backend, &format!("codex.memory.stage1_output:{stale_b}")).await;
    record.metadata.insert("usage_count".to_owned(), json!(1));
    record
        .metadata
        .insert("last_usage".to_owned(), json!(now - 35 * 86_400));
    backend
        .apply_graph_mutations_atomic(vec![replace_mutation(record)])
        .await
        .unwrap();

    // The selected baseline is preserved regardless of age.
    let mut record =
        read_node_record(&backend, &format!("codex.memory.stage1_output:{selected}")).await;
    record
        .metadata
        .insert("selected_for_phase2".to_owned(), json!(true));
    record.metadata.insert(
        "selected_for_phase2_source_updated_at".to_owned(),
        json!(stale),
    );
    backend
        .apply_graph_mutations_atomic(vec![replace_mutation(record)])
        .await
        .unwrap();

    // fresh_used was cited now; fresh_unused never was but is within window.
    assert_eq!(
        jobs.record_stage1_output_usage(&[fresh_used])
            .await
            .unwrap(),
        1
    );

    // A zero limit is a no-op.
    assert_eq!(
        jobs.prune_stage1_outputs_for_retention(30, 0)
            .await
            .unwrap(),
        0
    );
    assert!(jobs.get_stage1_output(tie).await.unwrap().is_some());

    // The limit prunes stalest-first: recency, then source_updated_at, then
    // thread id, so the tied tie row (smaller id) goes before stale_a.
    assert_eq!(
        jobs.prune_stage1_outputs_for_retention(30, 1)
            .await
            .unwrap(),
        1
    );
    assert!(jobs.get_stage1_output(tie).await.unwrap().is_none());
    assert!(jobs.get_stage1_output(stale_a).await.unwrap().is_some());

    assert_eq!(
        jobs.prune_stage1_outputs_for_retention(30, 1)
            .await
            .unwrap(),
        1
    );
    assert!(jobs.get_stage1_output(stale_a).await.unwrap().is_none());

    assert_eq!(
        jobs.prune_stage1_outputs_for_retention(30, 10)
            .await
            .unwrap(),
        1
    );
    assert!(jobs.get_stage1_output(stale_b).await.unwrap().is_none());

    // The selected baseline and fresh rows survive; another pass is a no-op.
    assert!(jobs.get_stage1_output(selected).await.unwrap().is_some());
    assert!(jobs.get_stage1_output(fresh_used).await.unwrap().is_some());
    assert!(
        jobs.get_stage1_output(fresh_unused)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        jobs.prune_stage1_outputs_for_retention(30, 10)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn memory_phase2_input_selection_ranks_usage_recency_and_filters_disabled_and_stale() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let worker = thread_id(1000);
    let now = Utc::now().timestamp();
    let day = 86_400;

    // Rank order intentionally differs from thread_id order so the final
    // thread_id-ASC sort is observable.
    let rank_first = thread_id(1003);
    let rank_second = thread_id(1001);
    let rank_third = thread_id(1002);
    let stale_unused = thread_id(1004);
    let stale_cited = thread_id(1005);
    let empty_content = thread_id(1006);
    let disabled = thread_id(1007);

    for thread in [
        rank_first,
        rank_second,
        rank_third,
        stale_unused,
        stale_cited,
        empty_content,
    ] {
        threads
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
    }
    let mut disabled_params = create_thread_params(disabled);
    disabled_params.metadata.memory_mode = ThreadMemoryMode::Disabled;
    threads.create_thread(disabled_params).await.unwrap();

    async fn seed(
        jobs: &KogwistarMemoryJobs<InMemoryStore>,
        thread: ThreadId,
        worker: ThreadId,
        source: i64,
        raw: &str,
        summary: &str,
    ) {
        let token = claim_token(jobs, thread, worker, source, 3600, 4).await;
        assert!(
            jobs.mark_stage1_job_succeeded(thread, &token, source, raw, summary, None)
                .await
                .unwrap()
        );
    }
    seed(&jobs, rank_first, worker, now - 10 * day, "raw", "summary").await;
    seed(&jobs, rank_second, worker, now - 20 * day, "raw", "summary").await;
    seed(&jobs, rank_third, worker, now - day, "raw", "summary").await;
    seed(
        &jobs,
        stale_unused,
        worker,
        now - 100 * day,
        "raw",
        "summary",
    )
    .await;
    seed(&jobs, stale_cited, worker, now - day, "raw", "summary").await;
    seed(&jobs, empty_content, worker, now - day, "", "").await;
    seed(&jobs, disabled, worker, now - day, "raw", "summary").await;

    async fn set_usage(
        backend: &Arc<InMemoryStore>,
        thread: ThreadId,
        usage_count: i64,
        last_usage: Option<i64>,
    ) {
        let mut record =
            read_node_record(backend, &format!("codex.memory.stage1_output:{thread}")).await;
        record
            .metadata
            .insert("usage_count".to_owned(), json!(usage_count));
        match last_usage {
            Some(value) => {
                record
                    .metadata
                    .insert("last_usage".to_owned(), json!(value));
            }
            None => {
                record.metadata.remove("last_usage");
            }
        }
        backend
            .apply_graph_mutations_atomic(vec![replace_mutation(record)])
            .await
            .unwrap();
    }
    set_usage(&backend, rank_first, 3, Some(now - 3600)).await;
    set_usage(&backend, rank_second, 0, Some(now - 1800)).await;
    set_usage(&backend, rank_third, 0, None).await;
    set_usage(&backend, stale_cited, 1, Some(now - 100 * day)).await;

    // Zero width short-circuits to an empty selection.
    assert!(
        jobs.get_phase2_input_selection(0, 30)
            .await
            .unwrap()
            .is_empty()
    );

    // Ranking: usage_count DESC, then COALESCE(last_usage, source_updated_at)
    // DESC. Disabled, stale, and empty-content rows are filtered out, and the
    // survivors come back in thread_id ASC order.
    let selection = jobs.get_phase2_input_selection(10, 30).await.unwrap();
    let selected: Vec<ThreadId> = selection.iter().map(|output| output.thread_id).collect();
    assert_eq!(selected, vec![rank_second, rank_third, rank_first]);
    assert!(selection.iter().all(|output| output.raw_memory == "raw"));

    // Top-N truncation keeps the top two ranked rows, still thread_id ASC.
    let truncated = jobs.get_phase2_input_selection(2, 30).await.unwrap();
    let truncated_ids: Vec<ThreadId> = truncated.iter().map(|output| output.thread_id).collect();
    assert_eq!(truncated_ids, vec![rank_second, rank_first]);
}

#[tokio::test]
async fn memory_stage1_outputs_for_global_lists_nonempty_enabled_threads_newest_first() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let worker = thread_id(1010);
    let now = Utc::now().timestamp();
    let hour = 3600;

    let tie_high = thread_id(1012);
    let tie_low = thread_id(1011);
    let middle = thread_id(1013);
    let oldest = thread_id(1014);
    let disabled = thread_id(1015);
    let empty_content = thread_id(1016);

    for thread in [tie_high, tie_low, middle, oldest, empty_content] {
        threads
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
    }
    let mut disabled_params = create_thread_params(disabled);
    disabled_params.metadata.memory_mode = ThreadMemoryMode::Disabled;
    threads.create_thread(disabled_params).await.unwrap();

    async fn seed(
        jobs: &KogwistarMemoryJobs<InMemoryStore>,
        thread: ThreadId,
        worker: ThreadId,
        source: i64,
        raw: &str,
        summary: &str,
    ) {
        let token = claim_token(jobs, thread, worker, source, 3600, 4).await;
        assert!(
            jobs.mark_stage1_job_succeeded(thread, &token, source, raw, summary, None)
                .await
                .unwrap()
        );
    }
    seed(&jobs, tie_high, worker, now - hour, "raw", "summary").await;
    seed(&jobs, tie_low, worker, now - hour, "raw", "summary").await;
    seed(&jobs, middle, worker, now - 2 * hour, "raw", "summary").await;
    seed(&jobs, oldest, worker, now - 3 * hour, "raw", "summary").await;
    seed(&jobs, empty_content, worker, now - hour, "", "").await;
    seed(&jobs, disabled, worker, now - hour, "raw", "summary").await;

    // Zero width short-circuits to an empty listing.
    assert!(
        jobs.list_stage1_outputs_for_global(0)
            .await
            .unwrap()
            .is_empty()
    );

    // Newest source first; same-source rows break ties by thread_id DESC;
    // disabled and empty-content rows are filtered out.
    let listed = jobs.list_stage1_outputs_for_global(10).await.unwrap();
    let listed_ids: Vec<ThreadId> = listed.iter().map(|output| output.thread_id).collect();
    assert_eq!(listed_ids, vec![tie_high, tie_low, middle, oldest]);

    // Top-N truncation keeps the two newest rows.
    let truncated = jobs.list_stage1_outputs_for_global(2).await.unwrap();
    let truncated_ids: Vec<ThreadId> = truncated.iter().map(|output| output.thread_id).collect();
    assert_eq!(truncated_ids, vec![tie_high, tie_low]);
}

#[tokio::test]
async fn memory_thread_polluted_marks_mode_and_enqueues_for_selected_baseline() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let worker = thread_id(1020);
    let current = thread_id(1021);
    let unselected = thread_id(1022);
    let selected = thread_id(1023);
    let control = thread_id(1024);
    let now = Utc::now().timestamp();
    let day = 86_400;

    for thread in [current, unselected, selected] {
        threads
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
    }

    // The unselected thread has a fresh non-empty output that never entered a
    // phase-2 baseline.
    let token = claim_token(&jobs, unselected, worker, now - 3 * day, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded(unselected, &token, now - 3 * day, "raw", "summary", None)
            .await
            .unwrap()
    );

    // Polluting an unselected thread flips the mode without enqueueing.
    assert!(
        jobs.mark_thread_memory_mode_polluted(unselected)
            .await
            .unwrap()
    );
    let record = read_node_record(&backend, &format!("codex.thread:{unselected}")).await;
    assert_eq!(
        record.metadata.get("memory_mode").and_then(Value::as_str),
        Some("polluted")
    );
    assert!(jobs.get_phase2_job().await.unwrap().is_none());

    // Marking an already-polluted thread is a no-op.
    assert!(
        !jobs
            .mark_thread_memory_mode_polluted(unselected)
            .await
            .unwrap()
    );

    // The selected thread participates in the phase-2 baseline, so polluting
    // it enqueues a consolidation job.
    let token = claim_token(&jobs, selected, worker, now - 2 * day, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded(selected, &token, now - 2 * day, "raw", "summary", None)
            .await
            .unwrap()
    );
    let mut record =
        read_node_record(&backend, &format!("codex.memory.stage1_output:{selected}")).await;
    record
        .metadata
        .insert("selected_for_phase2".to_owned(), json!(true));
    record.metadata.insert(
        "selected_for_phase2_source_updated_at".to_owned(),
        json!(now - 2 * day),
    );
    backend
        .apply_graph_mutations_atomic(vec![replace_mutation(record)])
        .await
        .unwrap();

    assert!(
        jobs.mark_thread_memory_mode_polluted(selected)
            .await
            .unwrap()
    );
    let phase2 = jobs
        .get_phase2_job()
        .await
        .unwrap()
        .expect("phase-2 job must be enqueued");
    assert!(phase2.input_watermark.is_some());

    // A clean enabled thread with a fresh output is still selectable.
    threads
        .create_thread(create_thread_params(control))
        .await
        .unwrap();
    let token = claim_token(&jobs, control, worker, now - day, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded(control, &token, now - day, "raw", "summary", None)
            .await
            .unwrap()
    );

    // Polluted threads drop out of the enabled-thread filters even though
    // their outputs are fresh and non-empty.
    let selection = jobs.get_phase2_input_selection(10, 30).await.unwrap();
    assert!(
        !selection
            .iter()
            .any(|output| output.thread_id == unselected)
    );
    assert!(!selection.iter().any(|output| output.thread_id == selected));
    assert!(selection.iter().any(|output| output.thread_id == control));
    let listed = jobs.list_stage1_outputs_for_global(10).await.unwrap();
    assert!(!listed.iter().any(|output| output.thread_id == unselected));

    // A polluted thread whose source is newer than its output is no longer a
    // startup-claim candidate.
    rewind_thread_updated_at(&backend, unselected, Utc::now() - Duration::hours(2)).await;
    let claims = jobs
        .claim_stage1_jobs_for_startup(
            current,
            Stage1StartupClaimParams {
                scan_limit: 10,
                max_claimed: 5,
                max_age_days: 30,
                min_rollout_idle_hours: 1,
                allowed_sources: &[],
                lease_seconds: 3600,
            },
        )
        .await
        .unwrap();
    assert!(!claims.iter().any(|claim| claim.thread_id == unselected));
}

#[tokio::test]
async fn memory_clear_removes_stage1_outputs_and_both_job_pipelines() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let thread = thread_id(1030);
    let worker = thread_id(1031);

    threads
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    let token = claim_token(&jobs, thread, worker, 100, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded(thread, &token, 100, "raw", "summary", None)
            .await
            .unwrap()
    );
    jobs.enqueue_global_consolidation(5).await.unwrap();
    assert!(matches!(
        jobs.try_claim_global_phase2_job(worker, 3600)
            .await
            .unwrap(),
        Phase2JobClaimOutcome::Claimed { .. }
    ));
    assert!(jobs.get_stage1_job(thread).await.unwrap().is_some());
    assert!(jobs.get_stage1_output(thread).await.unwrap().is_some());
    assert!(jobs.get_phase2_job().await.unwrap().is_some());

    // Clear removes every stage-1 output and both job pipelines, and is
    // idempotent.
    jobs.clear_memory_data().await.unwrap();
    assert!(jobs.get_stage1_job(thread).await.unwrap().is_none());
    assert!(jobs.get_stage1_output(thread).await.unwrap().is_none());
    assert!(jobs.get_phase2_job().await.unwrap().is_none());
    jobs.clear_memory_data().await.unwrap();

    // Thread state is not memory state: the thread record survives.
    threads
        .read_thread(ReadThreadParams {
            thread_id: thread,
            include_archived: false,
            include_history: false,
        })
        .await
        .unwrap();
}
