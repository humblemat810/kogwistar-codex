mod common;

use std::sync::{Arc, Mutex};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use chrono::Utc;
use codex_protocol::ThreadId;
use codex_state::{Phase2JobClaimOutcome, Stage1JobClaimOutcome};
use codex_thread_store::ThreadStore;
use kogwistar_codex::{
    KogwistarMemoryJobs, KogwistarThreadStore, Phase2AgentRunner, Phase2AgentStatus,
    Phase2Heartbeat, Phase2RunOutcome, Phase2Worker, Phase2WorkerParams, Phase2Workspace,
    Stage1OutputRecord,
};
use kogwistar_store::{
    GraphMutation, GraphMutationStore, GraphProjectionPageRead, GraphProjectionRead, GraphRecord,
    GraphScope, MetadataFilter,
};
use kogwistar_store_memory::InMemoryStore;
use serde_json::{Value, json};
use uuid::Uuid;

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

fn worker_params(worker: ThreadId) -> Phase2WorkerParams {
    Phase2WorkerParams {
        worker_id: worker,
        lease_seconds: 3600,
        retry_delay_seconds: 900,
        max_raw_memories: 10,
        max_unused_days: 30,
    }
}

struct FakeWorkspace {
    calls: Mutex<Vec<String>>,
    changed: bool,
    artifacts_valid: bool,
    fail: &'static str,
}

impl FakeWorkspace {
    fn new() -> Self {
        Self::build("", false, true)
    }

    fn changed() -> Self {
        Self::build("", true, false)
    }

    fn failing(method: &'static str) -> Self {
        Self::build(method, false, true)
    }

    fn failing_changed(method: &'static str) -> Self {
        Self::build(method, true, false)
    }

    fn build(fail: &'static str, changed: bool, artifacts_valid: bool) -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            changed,
            artifacts_valid,
            fail,
        }
    }

    async fn check(&self, label: &str) -> Result<()> {
        let mut calls = self.calls.lock().unwrap();
        if self.fail == label {
            return Err(anyhow!("workspace stage {label} failed"));
        }
        calls.push(label.to_owned());
        Ok(())
    }

    async fn check_counted(&self, label: &str, count: usize) -> Result<()> {
        let mut calls = self.calls.lock().unwrap();
        if self.fail == label {
            return Err(anyhow!("workspace stage {label} failed"));
        }
        calls.push(format!("{label}:{count}"));
        Ok(())
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl Phase2Workspace for FakeWorkspace {
    async fn prepare(&self) -> Result<()> {
        self.check("prepare").await
    }

    async fn sync_inputs(&self, inputs: &[Stage1OutputRecord]) -> Result<bool> {
        self.check_counted("sync_inputs", inputs.len()).await?;
        Ok(self.changed)
    }

    async fn artifacts_valid(&self) -> bool {
        self.calls
            .lock()
            .unwrap()
            .push("artifacts_valid".to_owned());
        self.artifacts_valid
    }

    async fn write_diff(&self) -> Result<()> {
        self.check("write_diff").await
    }

    async fn validate_artifacts(&self) -> Result<()> {
        self.check("validate_artifacts").await
    }

    async fn reset_baseline(&self) -> Result<()> {
        self.check("reset_baseline").await
    }
}

struct FakeAgent {
    calls: Mutex<Vec<usize>>,
    status: Phase2AgentStatus,
    fail_spawn: bool,
    steal: Option<Arc<InMemoryStore>>,
    lose_heartbeat: bool,
}

struct InternalThreadSpawnFailureAgent;

#[async_trait]
impl Phase2AgentRunner for InternalThreadSpawnFailureAgent {
    async fn run(
        &self,
        _inputs: &[Stage1OutputRecord],
        heartbeat: Arc<dyn Phase2Heartbeat>,
    ) -> Result<Phase2AgentStatus> {
        assert!(heartbeat.beat().await?);
        Err(anyhow!("internal thread spawn failed"))
    }
}

impl FakeAgent {
    fn completed() -> Self {
        Self::build(Phase2AgentStatus::Completed)
    }

    fn errored() -> Self {
        Self::build(Phase2AgentStatus::Errored)
    }

    fn failing_spawn() -> Self {
        let mut agent = Self::build(Phase2AgentStatus::Completed);
        agent.fail_spawn = true;
        agent
    }

    fn build(status: Phase2AgentStatus) -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            status,
            fail_spawn: false,
            steal: None,
            lose_heartbeat: false,
        }
    }

    fn calls(&self) -> Vec<usize> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl Phase2AgentRunner for FakeAgent {
    async fn run(
        &self,
        inputs: &[Stage1OutputRecord],
        heartbeat: Arc<dyn Phase2Heartbeat>,
    ) -> Result<Phase2AgentStatus> {
        self.calls.lock().unwrap().push(inputs.len());
        if self.fail_spawn {
            return Err(anyhow!("consolidation agent spawn failed"));
        }
        if let Some(store) = &self.steal {
            steal_phase2_ownership(store).await;
        }
        if self.lose_heartbeat {
            assert!(!heartbeat.beat().await?);
            return Ok(Phase2AgentStatus::Errored);
        }
        Ok(self.status)
    }
}

async fn steal_phase2_ownership(store: &Arc<InMemoryStore>) {
    let mut record = read_node_record(store, PHASE2_RECORD_ID).await;
    record
        .metadata
        .insert("ownership_token".to_owned(), json!("stolen"));
    store
        .apply_graph_mutations_atomic(vec![replace_mutation(record)])
        .await
        .unwrap();
}

#[tokio::test]
async fn phase2_worker_claim_skips_leave_workspace_and_job_untouched() {
    // A live lease keeps the singleton running: the worker must not touch it.
    let running_backend = backend();
    let jobs = KogwistarMemoryJobs::new(running_backend.clone(), "workspace-a");
    let worker_id = thread_id(2000);
    jobs.enqueue_global_consolidation(0).await.unwrap();
    let token = phase2_claim(&jobs, worker_id).await;
    let workspace = Arc::new(FakeWorkspace::new());
    let agent = Arc::new(FakeAgent::completed());
    let worker = Phase2Worker::new(
        jobs.clone(),
        workspace.clone(),
        agent.clone(),
        worker_params(worker_id),
    );
    assert!(matches!(
        worker.run_once().await.unwrap(),
        Phase2RunOutcome::SkippedClaim("skipped_running")
    ));
    assert!(workspace.calls().is_empty());
    assert!(agent.calls().is_empty());
    let metadata = read_node_record(&running_backend, PHASE2_RECORD_ID)
        .await
        .metadata;
    assert_eq!(
        metadata.get("status").and_then(Value::as_str),
        Some("running")
    );
    assert_eq!(
        metadata.get("ownership_token").and_then(Value::as_str),
        Some(token.as_str())
    );

    // A retry backoff window blocks claiming before the lease check.
    let retry_backend = backend();
    let jobs = KogwistarMemoryJobs::new(retry_backend.clone(), "workspace-a");
    jobs.enqueue_global_consolidation(0).await.unwrap();
    let token = phase2_claim(&jobs, worker_id).await;
    assert!(
        jobs.mark_global_phase2_job_failed(&token, "seed_failure", 900)
            .await
            .unwrap()
    );
    let workspace = Arc::new(FakeWorkspace::new());
    let agent = Arc::new(FakeAgent::completed());
    let worker = Phase2Worker::new(
        jobs.clone(),
        workspace.clone(),
        agent.clone(),
        worker_params(worker_id),
    );
    assert!(matches!(
        worker.run_once().await.unwrap(),
        Phase2RunOutcome::SkippedClaim("skipped_retry_unavailable")
    ));
    assert!(workspace.calls().is_empty());
    assert!(agent.calls().is_empty());
    let metadata = read_node_record(&retry_backend, PHASE2_RECORD_ID)
        .await
        .metadata;
    assert_eq!(
        metadata.get("status").and_then(Value::as_str),
        Some("error")
    );
    assert_eq!(
        metadata.get("last_error").and_then(Value::as_str),
        Some("seed_failure")
    );
    assert!(metadata.get("retry_at").and_then(Value::as_i64).is_some());

    // A fresh success keeps the six-hour cooldown closed.
    let cooldown_backend = backend();
    let jobs = KogwistarMemoryJobs::new(cooldown_backend.clone(), "workspace-a");
    jobs.enqueue_global_consolidation(0).await.unwrap();
    let token = phase2_claim(&jobs, worker_id).await;
    assert!(
        jobs.mark_global_phase2_job_succeeded(&token, 0, &[])
            .await
            .unwrap()
    );
    let workspace = Arc::new(FakeWorkspace::new());
    let agent = Arc::new(FakeAgent::completed());
    let worker = Phase2Worker::new(
        jobs.clone(),
        workspace.clone(),
        agent.clone(),
        worker_params(worker_id),
    );
    assert!(matches!(
        worker.run_once().await.unwrap(),
        Phase2RunOutcome::SkippedClaim("skipped_cooldown")
    ));
    assert!(workspace.calls().is_empty());
    assert!(agent.calls().is_empty());
    let metadata = read_node_record(&cooldown_backend, PHASE2_RECORD_ID)
        .await
        .metadata;
    assert_eq!(metadata.get("status").and_then(Value::as_str), Some("done"));
}

#[tokio::test]
async fn phase2_worker_success_path_advances_watermark_and_remarks_selection() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let worker_id = thread_id(2010);
    threads
        .create_thread(create_thread_params(worker_id))
        .await
        .unwrap();
    let source = Utc::now().timestamp();
    let seed = claim_token(&jobs, worker_id, thread_id(2011), source, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded(
            worker_id,
            &seed,
            source,
            "raw memory",
            "rollout summary",
            None
        )
        .await
        .unwrap()
    );
    jobs.enqueue_global_consolidation(0).await.unwrap();

    let workspace = Arc::new(FakeWorkspace::changed());
    let agent = Arc::new(FakeAgent::completed());
    let worker = Phase2Worker::new(
        jobs,
        workspace.clone(),
        agent.clone(),
        worker_params(thread_id(2012)),
    );
    assert!(matches!(
        worker.run_once().await.unwrap(),
        Phase2RunOutcome::Succeeded
    ));
    assert_eq!(
        workspace.calls(),
        [
            "prepare",
            "sync_inputs:1",
            "write_diff",
            "validate_artifacts",
            "reset_baseline"
        ]
    );
    assert_eq!(agent.calls(), [1]);
    let metadata = read_node_record(&backend, PHASE2_RECORD_ID).await.metadata;
    assert_eq!(metadata.get("status").and_then(Value::as_str), Some("done"));
    assert_eq!(
        metadata
            .get("last_success_watermark")
            .and_then(Value::as_i64),
        Some(source)
    );
    assert!(phase2_output_selected(&backend, worker_id, source).await);
}

#[tokio::test]
async fn phase2_worker_no_changes_with_valid_artifacts_succeeds_without_agent() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    jobs.enqueue_global_consolidation(5).await.unwrap();

    let workspace = Arc::new(FakeWorkspace::new());
    let agent = Arc::new(FakeAgent::completed());
    let worker = Phase2Worker::new(
        jobs,
        workspace.clone(),
        agent.clone(),
        worker_params(thread_id(2020)),
    );
    assert!(matches!(
        worker.run_once().await.unwrap(),
        Phase2RunOutcome::SucceededNoWorkspaceChanges
    ));
    assert_eq!(
        workspace.calls(),
        ["prepare", "sync_inputs:0", "artifacts_valid"]
    );
    assert!(agent.calls().is_empty());
    let metadata = read_node_record(&backend, PHASE2_RECORD_ID).await.metadata;
    assert_eq!(metadata.get("status").and_then(Value::as_str), Some("done"));
    assert_eq!(
        metadata
            .get("last_success_watermark")
            .and_then(Value::as_i64),
        Some(5)
    );
}

async fn run_failure_case(
    workspace: Arc<FakeWorkspace>,
    agent: Arc<dyn Phase2AgentRunner>,
    expected: &str,
) {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    jobs.enqueue_global_consolidation(0).await.unwrap();
    let worker = Phase2Worker::new(jobs, workspace, agent, worker_params(thread_id(2030)));
    match worker.run_once().await.unwrap() {
        Phase2RunOutcome::Failed(reason) => assert_eq!(reason, expected),
        other => panic!("expected Failed({expected}), got {other:?}"),
    }
    let metadata = read_node_record(&backend, PHASE2_RECORD_ID).await.metadata;
    assert_eq!(
        metadata.get("status").and_then(Value::as_str),
        Some("error")
    );
    assert_eq!(
        metadata.get("last_error").and_then(Value::as_str),
        Some(expected)
    );
    assert!(metadata.get("retry_at").and_then(Value::as_i64).is_some());
    assert_eq!(
        metadata.get("retry_remaining").and_then(Value::as_i64),
        Some(2)
    );
}

#[tokio::test]
async fn phase2_worker_failure_stages_mark_job_with_vendor_labels() {
    run_failure_case(
        Arc::new(FakeWorkspace::failing("prepare")),
        Arc::new(FakeAgent::completed()),
        "failed_prepare_workspace",
    )
    .await;
    run_failure_case(
        Arc::new(FakeWorkspace::failing_changed("sync_inputs")),
        Arc::new(FakeAgent::completed()),
        "failed_sync_workspace_inputs",
    )
    .await;
    run_failure_case(
        Arc::new(FakeWorkspace::failing_changed("write_diff")),
        Arc::new(FakeAgent::completed()),
        "failed_workspace_diff_file",
    )
    .await;
    run_failure_case(
        Arc::new(FakeWorkspace::changed()),
        Arc::new(FakeAgent::failing_spawn()),
        "failed_spawn_agent",
    )
    .await;
    run_failure_case(
        Arc::new(FakeWorkspace::changed()),
        Arc::new(InternalThreadSpawnFailureAgent),
        "failed_spawn_agent",
    )
    .await;
    run_failure_case(
        Arc::new(FakeWorkspace::changed()),
        Arc::new(FakeAgent::errored()),
        "failed_agent",
    )
    .await;
    run_failure_case(
        Arc::new(FakeWorkspace::failing_changed("validate_artifacts")),
        Arc::new(FakeAgent::completed()),
        "failed_invalid_artifacts",
    )
    .await;
    run_failure_case(
        Arc::new(FakeWorkspace::failing_changed("reset_baseline")),
        Arc::new(FakeAgent::completed()),
        "failed_workspace_commit",
    )
    .await;

    // A corrupted stage-1 output fails the load stage before workspace sync.
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let thread = thread_id(2040);
    threads
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    let source = Utc::now().timestamp();
    let seed = claim_token(&jobs, thread, thread_id(2041), source, 3600, 4).await;
    assert!(
        jobs.mark_stage1_job_succeeded(thread, &seed, source, "raw", "summary", None)
            .await
            .unwrap()
    );
    jobs.enqueue_global_consolidation(0).await.unwrap();
    let mut output =
        read_node_record(&backend, &format!("codex.memory.stage1_output:{thread}")).await;
    output.metadata.remove("rollout_summary");
    backend
        .apply_graph_mutations_atomic(vec![replace_mutation(output)])
        .await
        .unwrap();
    let worker = Phase2Worker::new(
        jobs,
        Arc::new(FakeWorkspace::new()),
        Arc::new(FakeAgent::completed()),
        worker_params(thread_id(2042)),
    );
    match worker.run_once().await.unwrap() {
        Phase2RunOutcome::Failed("failed_load_stage1_outputs") => {}
        other => panic!("expected failed_load_stage1_outputs, got {other:?}"),
    }
}

#[tokio::test]
async fn phase2_worker_lost_ownership_keeps_lease_and_skips_baseline_reset() {
    // Ownership stolen mid-run: the worker keeps the lease and skips reset.
    let ownership_lost_backend = backend();
    let jobs = KogwistarMemoryJobs::new(ownership_lost_backend.clone(), "workspace-a");
    jobs.enqueue_global_consolidation(0).await.unwrap();
    let agent = {
        let mut agent = FakeAgent::completed();
        agent.steal = Some(ownership_lost_backend.clone());
        agent
    };
    let workspace = Arc::new(FakeWorkspace::changed());
    let worker = Phase2Worker::new(
        jobs,
        workspace.clone(),
        Arc::new(agent),
        worker_params(thread_id(2050)),
    );
    assert!(matches!(
        worker.run_once().await.unwrap(),
        Phase2RunOutcome::OwnershipLost
    ));
    assert_eq!(
        workspace.calls(),
        [
            "prepare",
            "sync_inputs:0",
            "write_diff",
            "validate_artifacts"
        ]
    );
    let metadata = read_node_record(&ownership_lost_backend, PHASE2_RECORD_ID)
        .await
        .metadata;
    assert_eq!(
        metadata.get("status").and_then(Value::as_str),
        Some("running")
    );
    assert_eq!(
        metadata.get("ownership_token").and_then(Value::as_str),
        Some("stolen")
    );

    // A heartbeat loss with an errored agent still fails the attempt, but the
    // stolen row cannot be finalized by the old worker.
    let stolen_backend = backend();
    let jobs = KogwistarMemoryJobs::new(stolen_backend.clone(), "workspace-a");
    jobs.enqueue_global_consolidation(0).await.unwrap();
    let agent = {
        let mut agent = FakeAgent::errored();
        agent.steal = Some(stolen_backend.clone());
        agent.lose_heartbeat = true;
        agent
    };
    let worker = Phase2Worker::new(
        jobs,
        Arc::new(FakeWorkspace::changed()),
        Arc::new(agent),
        worker_params(thread_id(2051)),
    );
    assert!(matches!(
        worker.run_once().await.unwrap(),
        Phase2RunOutcome::Failed("failed_agent")
    ));
    let metadata = read_node_record(&stolen_backend, PHASE2_RECORD_ID)
        .await
        .metadata;
    assert_eq!(
        metadata.get("status").and_then(Value::as_str),
        Some("running")
    );
    assert_eq!(
        metadata.get("ownership_token").and_then(Value::as_str),
        Some("stolen")
    );
}
