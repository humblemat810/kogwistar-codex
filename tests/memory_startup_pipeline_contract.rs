mod common;

use std::sync::{Arc, Mutex};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use chrono::Utc;
use codex_protocol::ThreadId;
use codex_state::Stage1JobClaimOutcome;
use codex_thread_store::ThreadStore;
use kogwistar_codex::{
    KogwistarMemoryJobs, KogwistarThreadStore, MemoryStartupOutcome, MemoryStartupParams,
    MemoryStartupPipeline, Phase1Worker, Phase2AgentRunner, Phase2AgentStatus, Phase2Heartbeat,
    Phase2RunOutcome, Phase2Worker, Phase2WorkerParams, Phase2Workspace, RateLimitGuard,
    Stage1Extraction, Stage1Extractor, Stage1OutputRecord, Stage1RunSummary, Stage1StartupClaim,
    Stage1WorkerParams,
};
use kogwistar_store::{
    GraphMutationStore, GraphProjectionPageRead, GraphProjectionRead, GraphRecord, GraphScope,
    MetadataFilter,
};
use kogwistar_store_memory::InMemoryStore;
use serde_json::Value;

use common::{backend, create_thread_params, thread_id};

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

fn stage1_params(worker: ThreadId) -> Stage1WorkerParams {
    Stage1WorkerParams {
        worker_id: worker,
        lease_seconds: 3600,
        retry_delay_seconds: 900,
        scan_limit: 10,
        max_claimed: 5,
        max_age_days: 30,
        min_rollout_idle_hours: 0,
        allowed_sources: vec!["exec".to_owned()],
    }
}

fn phase2_params(worker: ThreadId) -> Phase2WorkerParams {
    Phase2WorkerParams {
        worker_id: worker,
        lease_seconds: 3600,
        retry_delay_seconds: 900,
        max_raw_memories: 10,
        max_unused_days: 30,
    }
}

fn startup_params() -> MemoryStartupParams {
    MemoryStartupParams {
        ephemeral: false,
        memory_tool_enabled: true,
        non_root_agent: false,
        prune_max_unused_days: 30,
        prune_limit: 10,
    }
}

type EventLog = Arc<Mutex<Vec<String>>>;

struct Fixture {
    backend: Arc<InMemoryStore>,
    jobs: KogwistarMemoryJobs<InMemoryStore>,
    thread_active: ThreadId,
    thread_stale: ThreadId,
}

/// One enabled thread ready for stage-1 extraction, one stale unselected
/// stage-1 output for retention pruning, and one enqueued global
/// consolidation job.
async fn fixture() -> Fixture {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let thread_active = thread_id(2201);
    let thread_stale = thread_id(2202);
    threads
        .create_thread(create_thread_params(thread_active))
        .await
        .unwrap();
    let stale_source = Utc::now().timestamp() - 35 * 86_400;
    seed_output(&jobs, thread_stale, thread_id(2199), stale_source).await;
    jobs.enqueue_global_consolidation(0).await.unwrap();
    Fixture {
        backend,
        jobs,
        thread_active,
        thread_stale,
    }
}

struct RecordingGuard {
    events: EventLog,
    jobs: KogwistarMemoryJobs<InMemoryStore>,
    stale_thread: ThreadId,
    outcome: std::result::Result<bool, String>,
}

#[async_trait]
impl RateLimitGuard for RecordingGuard {
    async fn rate_limits_ok(&self) -> Result<bool> {
        // The vendor prunes before the quota check; the stale output must
        // already be tombstoned when the guard runs.
        assert!(
            self.jobs
                .get_stage1_output(self.stale_thread)
                .await
                .unwrap()
                .is_none(),
            "prune must run before the rate-limit guard"
        );
        self.events.lock().unwrap().push("rate_limit".to_owned());
        match &self.outcome {
            Ok(value) => Ok(*value),
            Err(message) => Err(anyhow!(message.clone())),
        }
    }
}

struct RecordingExtractor {
    calls: Mutex<Vec<ThreadId>>,
    events: EventLog,
}

impl RecordingExtractor {
    fn calls(&self) -> Vec<ThreadId> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl Stage1Extractor for RecordingExtractor {
    async fn extract(&self, claim: &Stage1StartupClaim) -> Result<Stage1Extraction> {
        self.calls.lock().unwrap().push(claim.thread_id);
        self.events
            .lock()
            .unwrap()
            .push("phase1_extract".to_owned());
        Ok(Stage1Extraction {
            raw_memory: Some("raw memory".to_owned()),
            rollout_summary: "rollout summary".to_owned(),
            rollout_slug: None,
        })
    }
}

struct RecordingWorkspace {
    calls: Mutex<Vec<String>>,
}

#[async_trait]
impl Phase2Workspace for RecordingWorkspace {
    async fn prepare(&self) -> Result<()> {
        self.calls.lock().unwrap().push("prepare".to_owned());
        Ok(())
    }

    async fn sync_inputs(&self, inputs: &[Stage1OutputRecord]) -> Result<bool> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("sync_inputs:{}", inputs.len()));
        Ok(true)
    }

    async fn artifacts_valid(&self) -> bool {
        self.calls
            .lock()
            .unwrap()
            .push("artifacts_valid".to_owned());
        true
    }

    async fn write_diff(&self) -> Result<()> {
        self.calls.lock().unwrap().push("write_diff".to_owned());
        Ok(())
    }

    async fn validate_artifacts(&self) -> Result<()> {
        self.calls
            .lock()
            .unwrap()
            .push("validate_artifacts".to_owned());
        Ok(())
    }

    async fn reset_baseline(&self) -> Result<()> {
        self.calls.lock().unwrap().push("reset_baseline".to_owned());
        Ok(())
    }
}

struct RecordingAgent {
    calls: Mutex<Vec<usize>>,
    events: EventLog,
}

impl RecordingAgent {
    fn calls(&self) -> Vec<usize> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl Phase2AgentRunner for RecordingAgent {
    async fn run(
        &self,
        inputs: &[Stage1OutputRecord],
        _heartbeat: Arc<dyn Phase2Heartbeat>,
    ) -> Result<Phase2AgentStatus> {
        self.calls.lock().unwrap().push(inputs.len());
        self.events.lock().unwrap().push("phase2_agent".to_owned());
        Ok(Phase2AgentStatus::Completed)
    }
}

fn build_pipeline(
    jobs: KogwistarMemoryJobs<InMemoryStore>,
    extractor: Arc<RecordingExtractor>,
    agent: Arc<RecordingAgent>,
    guard: Arc<RecordingGuard>,
    params: MemoryStartupParams,
) -> MemoryStartupPipeline<InMemoryStore> {
    let phase1 = Phase1Worker::new(jobs.clone(), extractor, stage1_params(thread_id(2199)));
    let phase2 = Phase2Worker::new(
        jobs.clone(),
        Arc::new(RecordingWorkspace {
            calls: Mutex::new(Vec::new()),
        }),
        agent,
        phase2_params(thread_id(2198)),
    );
    MemoryStartupPipeline::new(jobs, phase1, phase2, guard, params)
}

async fn phase2_status(fx: &Fixture) -> Option<String> {
    let record = read_node_record(&fx.backend, PHASE2_RECORD_ID).await;
    record
        .metadata
        .get("status")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

#[tokio::test]
async fn startup_pipeline_skips_when_startup_gate_closed() {
    let fx = fixture().await;
    let events: EventLog = Arc::new(Mutex::new(Vec::new()));
    let extractor = Arc::new(RecordingExtractor {
        calls: Mutex::new(Vec::new()),
        events: events.clone(),
    });
    let agent = Arc::new(RecordingAgent {
        calls: Mutex::new(Vec::new()),
        events: events.clone(),
    });
    let guard = Arc::new(RecordingGuard {
        events: events.clone(),
        jobs: fx.jobs.clone(),
        stale_thread: fx.thread_stale,
        outcome: Ok(true),
    });

    for params in [
        MemoryStartupParams {
            ephemeral: true,
            ..startup_params()
        },
        MemoryStartupParams {
            memory_tool_enabled: false,
            ..startup_params()
        },
        MemoryStartupParams {
            non_root_agent: true,
            ..startup_params()
        },
    ] {
        let pipeline = build_pipeline(
            fx.jobs.clone(),
            extractor.clone(),
            agent.clone(),
            guard.clone(),
            params,
        );
        assert_eq!(
            pipeline.run_once().await.unwrap(),
            MemoryStartupOutcome::SkippedStartupGate
        );
    }

    // Nothing ran: the stale output survives, no extractor or agent call, no
    // event, and the consolidation job is still pending.
    assert!(
        fx.jobs
            .get_stage1_output(fx.thread_stale)
            .await
            .unwrap()
            .is_some()
    );
    assert!(extractor.calls().is_empty());
    assert!(agent.calls().is_empty());
    assert!(events.lock().unwrap().is_empty());
    assert_eq!(phase2_status(&fx).await.as_deref(), Some("pending"));
}

#[tokio::test]
async fn startup_pipeline_runs_prune_guard_phase1_phase2_in_order() {
    let fx = fixture().await;
    let events: EventLog = Arc::new(Mutex::new(Vec::new()));
    let extractor = Arc::new(RecordingExtractor {
        calls: Mutex::new(Vec::new()),
        events: events.clone(),
    });
    let agent = Arc::new(RecordingAgent {
        calls: Mutex::new(Vec::new()),
        events: events.clone(),
    });
    let guard = Arc::new(RecordingGuard {
        events: events.clone(),
        jobs: fx.jobs.clone(),
        stale_thread: fx.thread_stale,
        outcome: Ok(true),
    });
    let pipeline = build_pipeline(
        fx.jobs.clone(),
        extractor.clone(),
        agent.clone(),
        guard.clone(),
        startup_params(),
    );

    let outcome = pipeline.run_once().await.unwrap();
    assert_eq!(
        outcome,
        MemoryStartupOutcome::Completed {
            pruned: 1,
            stage1: Stage1RunSummary {
                claimed: 1,
                succeeded_with_output: 1,
                succeeded_no_output: 0,
                failed: 0,
            },
            stage2: Phase2RunOutcome::Succeeded,
        }
    );

    // Prune ran before the guard (asserted inside the guard), then phase 1
    // extraction, then the phase-2 consolidation agent.
    let logged = events.lock().unwrap().clone();
    assert_eq!(
        logged,
        vec![
            "rate_limit".to_owned(),
            "phase1_extract".to_owned(),
            "phase2_agent".to_owned(),
        ]
    );
    assert!(
        fx.jobs
            .get_stage1_output(fx.thread_stale)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        fx.jobs
            .get_stage1_output(fx.thread_active)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(phase2_status(&fx).await.as_deref(), Some("done"));
}

#[tokio::test]
async fn startup_pipeline_rate_limit_denial_prunes_but_skips_phases() {
    let fx = fixture().await;
    let events: EventLog = Arc::new(Mutex::new(Vec::new()));
    let extractor = Arc::new(RecordingExtractor {
        calls: Mutex::new(Vec::new()),
        events: events.clone(),
    });
    let agent = Arc::new(RecordingAgent {
        calls: Mutex::new(Vec::new()),
        events: events.clone(),
    });
    let guard = Arc::new(RecordingGuard {
        events: events.clone(),
        jobs: fx.jobs.clone(),
        stale_thread: fx.thread_stale,
        outcome: Ok(false),
    });
    let pipeline = build_pipeline(
        fx.jobs.clone(),
        extractor.clone(),
        agent.clone(),
        guard.clone(),
        startup_params(),
    );

    let outcome = pipeline.run_once().await.unwrap();
    assert_eq!(
        outcome,
        MemoryStartupOutcome::SkippedRateLimit { pruned: 1 }
    );

    // Prune still ran before the quota check; neither phase ran and the
    // consolidation job is still pending.
    assert!(
        fx.jobs
            .get_stage1_output(fx.thread_stale)
            .await
            .unwrap()
            .is_none()
    );
    assert!(extractor.calls().is_empty());
    assert!(agent.calls().is_empty());
    let logged = events.lock().unwrap().clone();
    assert_eq!(logged, vec!["rate_limit".to_owned()]);
    assert_eq!(phase2_status(&fx).await.as_deref(), Some("pending"));
}

#[tokio::test]
async fn startup_pipeline_rate_limit_error_fails_open_and_runs_phases() {
    let fx = fixture().await;
    let events: EventLog = Arc::new(Mutex::new(Vec::new()));
    let extractor = Arc::new(RecordingExtractor {
        calls: Mutex::new(Vec::new()),
        events: events.clone(),
    });
    let agent = Arc::new(RecordingAgent {
        calls: Mutex::new(Vec::new()),
        events: events.clone(),
    });
    let guard = Arc::new(RecordingGuard {
        events: events.clone(),
        jobs: fx.jobs.clone(),
        stale_thread: fx.thread_stale,
        outcome: Err("backend unreachable".to_owned()),
    });
    let pipeline = build_pipeline(
        fx.jobs.clone(),
        extractor.clone(),
        agent.clone(),
        guard.clone(),
        startup_params(),
    );

    let outcome = pipeline.run_once().await.unwrap();
    match outcome {
        MemoryStartupOutcome::Completed {
            pruned,
            stage1,
            stage2,
        } => {
            assert_eq!(pruned, 1);
            assert_eq!(
                stage1,
                Stage1RunSummary {
                    claimed: 1,
                    succeeded_with_output: 1,
                    succeeded_no_output: 0,
                    failed: 0,
                }
            );
            assert_eq!(stage2, Phase2RunOutcome::Succeeded);
        }
        other => panic!("expected Completed, got {other:?}"),
    }
    assert_eq!(extractor.calls(), vec![fx.thread_active]);
    assert_eq!(agent.calls().len(), 1);
    assert_eq!(phase2_status(&fx).await.as_deref(), Some("done"));
}

#[tokio::test]
async fn startup_pipeline_spawn_completes_in_background() {
    let fx = fixture().await;
    let events: EventLog = Arc::new(Mutex::new(Vec::new()));
    let extractor = Arc::new(RecordingExtractor {
        calls: Mutex::new(Vec::new()),
        events: events.clone(),
    });
    let agent = Arc::new(RecordingAgent {
        calls: Mutex::new(Vec::new()),
        events: events.clone(),
    });
    let guard = Arc::new(RecordingGuard {
        events: events.clone(),
        jobs: fx.jobs.clone(),
        stale_thread: fx.thread_stale,
        outcome: Ok(true),
    });
    let pipeline = Arc::new(build_pipeline(
        fx.jobs.clone(),
        extractor.clone(),
        agent.clone(),
        guard.clone(),
        startup_params(),
    ));

    let handle = pipeline.spawn();
    let outcome = handle.await.unwrap().unwrap();
    match outcome {
        MemoryStartupOutcome::Completed {
            pruned,
            stage1,
            stage2,
        } => {
            assert_eq!(pruned, 1);
            assert_eq!(stage1.claimed, 1);
            assert_eq!(stage2, Phase2RunOutcome::Succeeded);
        }
        other => panic!("expected Completed, got {other:?}"),
    }
    assert_eq!(extractor.calls(), vec![fx.thread_active]);
    assert_eq!(agent.calls().len(), 1);
    assert_eq!(phase2_status(&fx).await.as_deref(), Some("done"));
}
