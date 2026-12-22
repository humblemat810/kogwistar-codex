mod common;

use codex_protocol::ThreadId;
use codex_state::Stage1JobClaimOutcome;
use kogwistar_codex::{KogwistarMemoryJobs, Stage1JobRecord};
use kogwistar_store_memory::InMemoryStore;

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
