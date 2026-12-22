mod common;

use std::sync::Arc;

use chrono::Utc;
use codex_protocol::ThreadId;
use codex_state::{Phase2JobClaimOutcome, Stage1JobClaimOutcome};
use kogwistar_codex::{KogwistarMemoryJobs, Stage1JobRecord};
use kogwistar_store::{
    GraphMutation, GraphMutationStore, GraphProjectionPageRead, GraphProjectionRead, GraphRecord,
    GraphScope, MetadataFilter,
};
use kogwistar_store_memory::InMemoryStore;
use serde_json::{Value, json};
use uuid::Uuid;

use common::{backend, thread_id};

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
