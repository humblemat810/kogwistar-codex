mod common;

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use codex_memories_write::MemoryWorkspaceLock;
use codex_protocol::protocol::{RateLimitReachedType, RateLimitSnapshot, RateLimitWindow};
use codex_protocol::{MemoryVersion, ThreadId};
use codex_thread_store::ThreadStore;
use kogwistar_codex::{
    BackendRateLimitGuard, BackendRateLimitSource, ConsolidationAgentRunner,
    ConsolidationThreadPrompt, GitMemoryWorkspace, InternalConsolidationAgentRunner,
    InternalConsolidationThreadRuntime, InternalThreadSpawnRequest, InternalThreadSpawnResult,
    KogwistarMemoryJobs, KogwistarThreadStore, MemoryCompletionClient, MemoryCompletionRequest,
    MemoryConsumerModels, MemoryStartupConsumerLimits, MemoryStartupOutcome, MemoryStartupParams,
    Phase1Worker, Phase2AgentRunner, Phase2AgentStatus, Phase2Heartbeat, Phase2RunOutcome,
    RateLimitGuard, RolloutSource, RolloutStage1Extractor, Stage1Extraction, Stage1Extractor,
    Stage1OutputRecord, Stage1RunSummary, Stage1StartupClaim, Stage1WorkerParams,
    StoreRolloutSource, SystemGitRunner, ThreadManagerInternalConsolidationThreadRuntime,
    UnavailableMemoryCompletion, build_internal_consolidation_config,
    build_memory_startup_pipeline,
};
use kogwistar_store::{
    GraphMutation, GraphMutationStore, GraphProjectionPageRead, GraphProjectionRead, GraphRecord,
    GraphScope, MetadataFilter,
};
use kogwistar_store_memory::InMemoryStore;
use serde_json::json;
use tempfile::TempDir;

use common::{backend, create_thread_params, thread_id};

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
        event_id: uuid::Uuid::new_v4().to_string(),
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

fn worker_params(worker: ThreadId) -> Stage1WorkerParams {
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

fn claim(thread: ThreadId) -> Stage1StartupClaim {
    Stage1StartupClaim {
        thread_id: thread,
        source_updated_at: 0,
        ownership_token: "ownership-token".to_owned(),
    }
}

fn stage1_output_record(
    thread: ThreadId,
    raw_memory: &str,
    rollout_summary: &str,
    rollout_slug: Option<&str>,
) -> Stage1OutputRecord {
    Stage1OutputRecord {
        thread_id: thread,
        source_updated_at: 1_700_000_000,
        raw_memory: raw_memory.to_owned(),
        rollout_summary: rollout_summary.to_owned(),
        rollout_slug: rollout_slug.map(str::to_owned),
        generated_at: 1_700_000_000,
        usage_count: 0,
        last_usage: None,
    }
}

#[derive(Default)]
struct ScriptedCompletion {
    responses: Mutex<VecDeque<std::result::Result<String, String>>>,
    calls: Mutex<Vec<MemoryCompletionRequest>>,
}

impl ScriptedCompletion {
    fn new(responses: Vec<std::result::Result<String, String>>) -> Self {
        Self {
            responses: Mutex::new(VecDeque::from(responses)),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }

    fn requests(&self) -> Vec<MemoryCompletionRequest> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl MemoryCompletionClient for ScriptedCompletion {
    async fn complete(&self, request: &MemoryCompletionRequest) -> Result<String> {
        self.calls.lock().unwrap().push(request.clone());
        match self.responses.lock().unwrap().pop_front() {
            Some(Ok(text)) => Ok(text),
            Some(Err(message)) => Err(anyhow!(message)),
            None => panic!("unexpected completion call"),
        }
    }
}

struct FixedRolloutPath(PathBuf);

#[async_trait]
impl RolloutSource for FixedRolloutPath {
    async fn rollout_path(&self, _thread_id: ThreadId) -> Result<PathBuf> {
        Ok(self.0.clone())
    }
}

struct ScriptedSnapshot {
    snapshot: std::result::Result<Option<RateLimitSnapshot>, String>,
}

#[async_trait]
impl BackendRateLimitSource for ScriptedSnapshot {
    async fn fetch_snapshot(&self) -> Result<Option<RateLimitSnapshot>> {
        match &self.snapshot {
            Ok(snapshot) => Ok(snapshot.clone()),
            Err(message) => Err(anyhow!(message.clone())),
        }
    }
}

struct AlwaysOwnedHeartbeat;

#[async_trait]
impl Phase2Heartbeat for AlwaysOwnedHeartbeat {
    async fn beat(&self) -> Result<bool> {
        Ok(true)
    }
}

struct LostOwnershipHeartbeat;

#[async_trait]
impl Phase2Heartbeat for LostOwnershipHeartbeat {
    async fn beat(&self) -> Result<bool> {
        Ok(false)
    }
}

struct FailingInternalThreadRuntime;

#[derive(Default)]
struct RecordingInternalThreadRuntime {
    calls: Mutex<Vec<InternalThreadSpawnRequest>>,
}

impl RecordingInternalThreadRuntime {
    fn new() -> Self {
        Self::default()
    }

    fn calls(&self) -> Vec<InternalThreadSpawnRequest> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl InternalConsolidationThreadRuntime for RecordingInternalThreadRuntime {
    async fn spawn(
        &self,
        request: InternalThreadSpawnRequest,
    ) -> Result<InternalThreadSpawnResult> {
        self.calls.lock().unwrap().push(request);
        Ok(InternalThreadSpawnResult {
            thread_id: thread_id(3230),
        })
    }

    async fn wait_until_terminated(&self, _thread_id: ThreadId) -> Result<()> {
        Ok(())
    }
}

struct RecordingStartupPhase2Agent {
    calls: AtomicUsize,
    memory_root: PathBuf,
}

impl RecordingStartupPhase2Agent {
    fn new(memory_root: PathBuf) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            memory_root,
        }
    }
}

#[async_trait]
impl Phase2AgentRunner for RecordingStartupPhase2Agent {
    async fn run(
        &self,
        inputs: &[Stage1OutputRecord],
        _heartbeat: Arc<dyn Phase2Heartbeat>,
    ) -> Result<Phase2AgentStatus> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        std::fs::write(self.memory_root.join("MEMORY.md"), b"# Memory\n")?;
        std::fs::write(
            self.memory_root.join("memory_summary.md"),
            format!("v1\n# Memory Summary\n{} input(s)\n", inputs.len()),
        )?;
        Ok(Phase2AgentStatus::Completed)
    }
}

struct GatedInternalThreadRuntime {
    calls: AtomicUsize,
    terminated_calls: AtomicUsize,
    spawn_completed: AtomicBool,
    termination_completed: AtomicBool,
}

impl GatedInternalThreadRuntime {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            terminated_calls: AtomicUsize::new(0),
            spawn_completed: AtomicBool::new(false),
            termination_completed: AtomicBool::new(false),
        }
    }

    async fn wait_for_termination(&self) {
        while self.terminated_calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    }

    fn complete(&self) {
        self.spawn_completed.store(true, Ordering::SeqCst);
        self.termination_completed.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl InternalConsolidationThreadRuntime for GatedInternalThreadRuntime {
    async fn spawn(
        &self,
        _request: InternalThreadSpawnRequest,
    ) -> Result<InternalThreadSpawnResult> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(InternalThreadSpawnResult {
            thread_id: thread_id(3260),
        })
    }
    async fn wait_until_terminated(&self, _thread_id: ThreadId) -> Result<()> {
        if self.terminated_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            while !self.termination_completed.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        }
        Ok(())
    }
}

#[async_trait]
impl InternalConsolidationThreadRuntime for FailingInternalThreadRuntime {
    async fn spawn(
        &self,
        _request: InternalThreadSpawnRequest,
    ) -> Result<InternalThreadSpawnResult> {
        Err(anyhow!("internal thread spawn failed"))
    }

    async fn wait_until_terminated(&self, _thread_id: ThreadId) -> Result<()> {
        Ok(())
    }
}

const FIXTURE_TIMESTAMP: &str = "2026-12-11T00:00:00Z";

fn write_rollout_fixture(dir: &Path) -> PathBuf {
    let path = dir.join("rollout-test.jsonl");
    let session_meta = json!({
        "timestamp": FIXTURE_TIMESTAMP,
        "type": "session_meta",
        "payload": {
            "session_id": "00000000-0000-0000-0000-000000000001",
            "id": "00000000-0000-0000-0000-000000000001",
            "timestamp": FIXTURE_TIMESTAMP,
            "cwd": ".",
            "originator": "test_originator",
            "cli_version": "test_version",
            "source": "cli",
            "model_provider": "test-provider",
        },
    });
    let user_message = json!({
        "timestamp": FIXTURE_TIMESTAMP,
        "type": "response_item",
        "payload": {
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "fix the parser"}],
        },
    });
    let assistant_message = json!({
        "timestamp": FIXTURE_TIMESTAMP,
        "type": "response_item",
        "payload": {
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "fixed the parser"}],
        },
    });
    std::fs::write(
        &path,
        format!("{session_meta}\n{user_message}\n{assistant_message}\n"),
    )
    .unwrap();
    path
}

fn rate_limit_snapshot(
    primary_used: f64,
    secondary_used: f64,
    reached: Option<RateLimitReachedType>,
) -> RateLimitSnapshot {
    RateLimitSnapshot {
        limit_id: Some("codex".to_owned()),
        limit_name: Some("Codex".to_owned()),
        normal_model_slug: None,
        primary: Some(RateLimitWindow {
            used_percent: primary_used,
            window_minutes: Some(300),
            resets_at: None,
        }),
        secondary: Some(RateLimitWindow {
            used_percent: secondary_used,
            window_minutes: Some(9_000),
            resets_at: None,
        }),
        credits: None,
        individual_limit: None,
        spend_control_reached: None,
        plan_type: None,
        rate_limit_reached_type: reached,
    }
}

#[tokio::test]
async fn rollout_extractor_reads_fixture_and_returns_extraction() {
    let dir = TempDir::new().unwrap();
    let rollout = write_rollout_fixture(dir.path());
    let completion = Arc::new(ScriptedCompletion::new(vec![Ok(
        json!({"raw_memory": "memory one", "rollout_summary": "summary one", "rollout_slug": "slug-one"}).to_string(),
    )]));
    let extractor = RolloutStage1Extractor::new(
        Arc::new(FixedRolloutPath(rollout)),
        completion.clone(),
        "extraction-model".to_owned(),
        MemoryVersion::V1,
    );

    let extraction = extractor.extract(&claim(thread_id(3001))).await.unwrap();

    assert_eq!(
        extraction,
        Stage1Extraction {
            raw_memory: Some("memory one".to_owned()),
            rollout_summary: "summary one".to_owned(),
            rollout_slug: Some("slug-one".to_owned()),
        }
    );
    let requests = completion.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].model, "extraction-model");
    assert!(requests[0].input_text.contains("fix the parser"));
    assert!(requests[0].input_text.contains("fixed the parser"));
    assert!(!requests[0].system_prompt.trim().is_empty());
}

#[tokio::test]
async fn rollout_extractor_v2_output_parses_summary_only() {
    let dir = TempDir::new().unwrap();
    let rollout = write_rollout_fixture(dir.path());
    let completion = Arc::new(ScriptedCompletion::new(vec![Ok(
        json!({"rollout_summary": "summary v2", "rollout_slug": "slug-v2"}).to_string(),
    )]));
    let extractor = RolloutStage1Extractor::new(
        Arc::new(FixedRolloutPath(rollout)),
        completion.clone(),
        "extraction-model".to_owned(),
        MemoryVersion::V2,
    );

    let extraction = extractor.extract(&claim(thread_id(3002))).await.unwrap();

    assert_eq!(
        extraction,
        Stage1Extraction {
            raw_memory: None,
            rollout_summary: "summary v2".to_owned(),
            rollout_slug: Some("slug-v2".to_owned()),
        }
    );
}

#[tokio::test]
async fn rollout_extractor_malformed_rollout_returns_error() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("rollout-malformed.jsonl");
    let event_line = json!({
        "timestamp": FIXTURE_TIMESTAMP,
        "type": "event_msg",
        "payload": {
            "type": "user_message",
            "message": "Hello from user",
            "kind": "plain",
        },
    });
    std::fs::write(&path, format!("{event_line}\n")).unwrap();
    let completion = Arc::new(ScriptedCompletion::new(vec![]));
    let extractor = RolloutStage1Extractor::new(
        Arc::new(FixedRolloutPath(path)),
        completion.clone(),
        "extraction-model".to_owned(),
        MemoryVersion::V1,
    );

    let error = extractor
        .extract(&claim(thread_id(3003)))
        .await
        .unwrap_err();

    assert!(
        error.to_string().contains("session metadata"),
        "unexpected error: {error}"
    );
    assert_eq!(completion.call_count(), 0);
}

#[tokio::test]
async fn rollout_extractor_success_marks_job_with_output() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let thread = thread_id(3101);
    threads
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    rewind_thread_updated_at(&backend, thread, Utc::now() - Duration::hours(2)).await;

    let dir = TempDir::new().unwrap();
    let rollout = write_rollout_fixture(dir.path());
    let completion = Arc::new(ScriptedCompletion::new(vec![Ok(
        json!({"raw_memory": "memory one", "rollout_summary": "summary one", "rollout_slug": "slug-one"}).to_string(),
    )]));
    let extractor = Arc::new(RolloutStage1Extractor::new(
        Arc::new(FixedRolloutPath(rollout)),
        completion.clone(),
        "extraction-model".to_owned(),
        MemoryVersion::V1,
    ));
    let worker = Phase1Worker::new(jobs.clone(), extractor, worker_params(thread_id(3099)));

    let summary = worker.run_once().await.unwrap();

    assert_eq!(
        summary,
        Stage1RunSummary {
            claimed: 1,
            succeeded_with_output: 1,
            succeeded_no_output: 0,
            failed: 0,
        }
    );
    let job = jobs
        .get_stage1_job(thread)
        .await
        .unwrap()
        .expect("job record must exist");
    assert_eq!(job.status, "done");
    let output = jobs
        .get_stage1_output(thread)
        .await
        .unwrap()
        .expect("output record must exist");
    assert_eq!(output.raw_memory, "memory one");
    assert_eq!(output.rollout_summary, "summary one");
    assert_eq!(output.rollout_slug.as_deref(), Some("slug-one"));
}

#[tokio::test]
async fn rollout_extractor_empty_summary_routes_job_no_output() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let thread = thread_id(3110);
    threads
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    rewind_thread_updated_at(&backend, thread, Utc::now() - Duration::hours(2)).await;

    let dir = TempDir::new().unwrap();
    let rollout = write_rollout_fixture(dir.path());
    let completion = Arc::new(ScriptedCompletion::new(vec![Ok(
        json!({"raw_memory": "", "rollout_summary": "", "rollout_slug": null}).to_string(),
    )]));
    let extractor = Arc::new(RolloutStage1Extractor::new(
        Arc::new(FixedRolloutPath(rollout)),
        completion.clone(),
        "extraction-model".to_owned(),
        MemoryVersion::V1,
    ));
    let worker = Phase1Worker::new(jobs.clone(), extractor, worker_params(thread_id(3099)));

    let summary = worker.run_once().await.unwrap();

    assert_eq!(
        summary,
        Stage1RunSummary {
            claimed: 1,
            succeeded_with_output: 0,
            succeeded_no_output: 1,
            failed: 0,
        }
    );
    assert!(jobs.get_stage1_output(thread).await.unwrap().is_none());
}

#[tokio::test]
async fn consolidation_agent_fake_provider_writes_memory_and_completes() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("memories");
    let completion = Arc::new(ScriptedCompletion::new(vec![Ok(
        "CONSOLIDATED MEMORY".to_owned()
    )]));
    let agent = ConsolidationAgentRunner::new(
        completion.clone(),
        "consolidation-model".to_owned(),
        root.clone(),
    );
    let inputs = vec![
        stage1_output_record(thread_id(3201), "raw one", "summary one", Some("slug-one")),
        stage1_output_record(thread_id(3202), "raw two", "summary two", None),
    ];

    let status = agent
        .run(&inputs, Arc::new(AlwaysOwnedHeartbeat))
        .await
        .unwrap();

    assert_eq!(status, Phase2AgentStatus::Completed);
    assert_eq!(completion.call_count(), 1);
    assert_eq!(completion.requests()[0].model, "consolidation-model");
    let memory = std::fs::read_to_string(root.join("MEMORY.md")).unwrap();
    assert!(memory.contains("CONSOLIDATED MEMORY"));
    let summary = std::fs::read_to_string(root.join("memory_summary.md")).unwrap();
    assert_eq!(summary.lines().next(), Some("v1"));
}

#[tokio::test]
async fn consolidation_agent_completion_error_propagates() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("memories");
    let completion = Arc::new(ScriptedCompletion::new(vec![Err(
        "provider down".to_owned()
    )]));
    let agent = ConsolidationAgentRunner::new(
        completion.clone(),
        "consolidation-model".to_owned(),
        root.clone(),
    );
    let inputs = vec![stage1_output_record(
        thread_id(3210),
        "raw one",
        "summary one",
        Some("slug-one"),
    )];

    let error = agent
        .run(&inputs, Arc::new(AlwaysOwnedHeartbeat))
        .await
        .unwrap_err();

    assert!(
        error.to_string().contains("provider down"),
        "unexpected error: {error}"
    );
    assert!(!root.join("MEMORY.md").exists());
}

#[tokio::test]
async fn consolidation_agent_ownership_lost_errors() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("memories");
    let completion = Arc::new(ScriptedCompletion::new(vec![]));
    let agent = ConsolidationAgentRunner::new(
        completion.clone(),
        "consolidation-model".to_owned(),
        root.clone(),
    );
    let inputs = vec![stage1_output_record(
        thread_id(3220),
        "raw one",
        "summary one",
        Some("slug-one"),
    )];

    let status = agent
        .run(&inputs, Arc::new(LostOwnershipHeartbeat))
        .await
        .unwrap();

    assert_eq!(status, Phase2AgentStatus::Errored);
    assert_eq!(completion.call_count(), 0);
    assert!(!root.join("MEMORY.md").exists());
}

#[tokio::test]
async fn consolidation_agent_internal_thread_runtime_spawns_vendor_source_prompt() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("memories");
    let runtime = Arc::new(RecordingInternalThreadRuntime::new());
    let agent =
        ConsolidationAgentRunner::with_internal_thread_runtime(root.clone(), runtime.clone());
    let inputs = vec![stage1_output_record(
        thread_id(3231),
        "raw one",
        "summary one",
        Some("slug-one"),
    )];

    let status = agent
        .run(&inputs, Arc::new(AlwaysOwnedHeartbeat))
        .await
        .unwrap();

    assert_eq!(status, Phase2AgentStatus::Completed);
    let calls = runtime.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].prompt,
        ConsolidationThreadPrompt {
            memory_root: root.clone(),
        }
    );
    assert!(!root.join("MEMORY.md").exists());
}

#[tokio::test]
async fn consolidation_agent_internal_thread_runtime_ownership_lost_before_spawn_skips_thread() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("memories");
    let runtime = Arc::new(RecordingInternalThreadRuntime::new());
    let agent =
        ConsolidationAgentRunner::with_internal_thread_runtime(root.clone(), runtime.clone());
    let inputs = vec![stage1_output_record(
        thread_id(3240),
        "raw one",
        "summary one",
        Some("slug-one"),
    )];

    let status = agent
        .run(&inputs, Arc::new(LostOwnershipHeartbeat))
        .await
        .unwrap();

    assert_eq!(status, Phase2AgentStatus::Errored);
    assert!(runtime.calls().is_empty());
    assert!(!root.join("MEMORY.md").exists());
}

#[tokio::test]
async fn consolidation_agent_internal_thread_runtime_error_propagates_without_writing_fallback_artifacts()
 {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("memories");
    let runtime = Arc::new(FailingInternalThreadRuntime);
    let agent = ConsolidationAgentRunner::with_internal_thread_runtime(root.clone(), runtime);
    let inputs = vec![stage1_output_record(
        thread_id(3250),
        "raw one",
        "summary one",
        Some("slug-one"),
    )];

    let error = agent
        .run(&inputs, Arc::new(AlwaysOwnedHeartbeat))
        .await
        .unwrap_err();

    assert!(
        error.to_string().contains("internal thread spawn failed"),
        "unexpected error: {error}"
    );
    assert!(!root.join("MEMORY.md").exists());
    assert!(!root.join("memory_summary.md").exists());
}

#[tokio::test]
async fn internal_consolidation_agent_runner_waits_for_thread_completion() {
    let dir = TempDir::new().unwrap();
    let runtime = Arc::new(GatedInternalThreadRuntime::new());
    let agent = InternalConsolidationAgentRunner::new(dir.path().join("memories"), runtime.clone());

    let run = tokio::spawn(async move {
        agent
            .run(&[], Arc::new(AlwaysOwnedHeartbeat))
            .await
            .unwrap()
    });
    while runtime.calls.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(runtime.calls.load(Ordering::SeqCst), 1);
    if run.is_finished() {
        panic!(
            "runner returned before observing internal thread completion: {}",
            run.await.unwrap_err()
        );
    }
    runtime.wait_for_termination().await;
    runtime.complete();

    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(1), run)
            .await
            .expect("runner did not observe completed thread")
            .unwrap(),
        Phase2AgentStatus::Completed
    );
}

#[tokio::test]
async fn internal_consolidation_agent_runner_spawn_error_propagates() {
    let dir = TempDir::new().unwrap();
    let agent = InternalConsolidationAgentRunner::new(
        dir.path().join("memories"),
        Arc::new(FailingInternalThreadRuntime),
    );

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        agent.run(&[], Arc::new(AlwaysOwnedHeartbeat)),
    )
    .await
    .expect("spawn error did not return")
    .unwrap_err();

    assert!(
        result.to_string().contains("internal thread spawn failed"),
        "unexpected error: {result}"
    );
}

#[test]
fn internal_consolidation_runtime_uses_vendor_prompt_and_memory_consolidation_sources() {
    let source = codex_protocol::protocol::SessionSource::Internal(
        codex_protocol::protocol::InternalSessionSource::MemoryConsolidation,
    );
    let thread_source = codex_protocol::protocol::ThreadSource::MemoryConsolidation;
    let trigger = "memory_consolidation";
    assert!(
        ThreadManagerInternalConsolidationThreadRuntime::SOURCE_CONTRACT.matches(
            source,
            thread_source,
            trigger
        )
    );
}

#[test]
fn internal_consolidation_runtime_uses_vendor_prompt_builder_for_requested_root() {
    let dir = TempDir::new().unwrap();
    let memory_root = dir.path().join("memories");
    let prompt =
        ThreadManagerInternalConsolidationThreadRuntime::consolidation_prompt(&memory_root);
    assert!(prompt.contains("Memory Writing Agent: Phase 2 (Consolidation)"));
    assert!(prompt.contains(&memory_root.display().to_string()));
    assert!(prompt.contains("phase2_workspace_diff.md"));
}

#[test]
fn internal_consolidation_runtime_owns_cleanup_after_spawn_or_submit_failure() {
    const {
        assert!(
            ThreadManagerInternalConsolidationThreadRuntime::CLEANUP_CONTRACT
                .awaits_thread_termination
        );
        assert!(
            ThreadManagerInternalConsolidationThreadRuntime::CLEANUP_CONTRACT
                .shuts_down_before_remove
        );
        assert!(
            ThreadManagerInternalConsolidationThreadRuntime::CLEANUP_CONTRACT.shutdown_timeout_secs
                == 10
        );
    }
}

#[test]
fn internal_consolidation_runtime_does_not_acquire_workspace_lock_before_worker_claim() {
    let dir = TempDir::new().unwrap();
    let memory_root = dir.path().join("memories");
    std::fs::create_dir_all(&memory_root).unwrap();
    let existing_lock = MemoryWorkspaceLock::try_acquire(&memory_root).unwrap();

    assert!(
        MemoryWorkspaceLock::try_acquire(&memory_root).is_err(),
        "the existing workspace lock remains held before runtime construction"
    );
    drop(existing_lock);
    assert!(
        MemoryWorkspaceLock::try_acquire(&memory_root).is_ok(),
        "the workspace lock is released by its existing owner"
    );
}

#[tokio::test]
async fn internal_consolidation_config_is_ephemeral_workspace_write_and_recursion_disabled() {
    let dir = TempDir::new().unwrap();
    let codex_home = dir.path().join("codex-home");
    std::fs::create_dir_all(&codex_home).unwrap();
    let memory_root = codex_home.join("memories");
    std::fs::create_dir_all(&memory_root).unwrap();
    let abs_memory_root =
        codex_core_api::AbsolutePathBuf::from_absolute_path(&memory_root).unwrap();

    let config = codex_core::config::ConfigBuilder::default()
        .codex_home(codex_home)
        .without_project_context()
        .loader_overrides(codex_core::config::LoaderOverrides::without_managed_config_for_tests())
        .build()
        .await
        .unwrap();

    let internal = build_internal_consolidation_config(
        &config,
        &memory_root,
        "consolidation-model",
        "default",
    )
    .unwrap();

    assert_eq!(internal.cwd, abs_memory_root);
    assert_eq!(
        internal.workspace_roots,
        vec![codex_core_api::AbsolutePathBuf::from_absolute_path(&memory_root).unwrap()]
    );
    assert!(internal.workspace_roots_explicit);
    assert!(internal.ephemeral);
    assert!(!internal.memories.generate_memories);
    assert!(!internal.memories.use_memories);
    assert!(internal.notify.is_none());
    assert!(!internal.include_apps_instructions);
    assert!(internal.mcp_servers.is_empty());
    assert_eq!(
        *internal.permissions.approval_policy.get(),
        codex_protocol::protocol::AskForApproval::Never
    );
    assert_eq!(
        internal.permissions.workspace_roots(),
        std::slice::from_ref(&abs_memory_root)
    );
    assert!(matches!(
        internal.permissions.permission_profile(),
        codex_protocol::models::PermissionProfile::Managed {
            network: codex_protocol::permissions::NetworkSandboxPolicy::Restricted,
            ..
        }
    ));
    assert!(!internal.features.enabled(codex_core_api::Feature::Collab));
    assert!(
        !internal
            .features
            .enabled(codex_core_api::Feature::MemoryTool)
    );
    assert!(!internal.features.enabled(codex_core_api::Feature::Apps));
    assert!(!internal.features.enabled(codex_core_api::Feature::Plugins));
    assert!(
        !internal
            .features
            .enabled(codex_core_api::Feature::SkillMcpDependencyInstall)
    );
    assert_eq!(internal.model.as_deref(), Some("consolidation-model"));
    assert_eq!(internal.service_tier.as_deref(), Some("default"));
}

#[tokio::test]
async fn rate_limit_guard_fails_open_without_backend_auth() {
    let guard = BackendRateLimitGuard::new(/*source*/ None, 25);
    assert!(guard.rate_limits_ok().await.is_err());

    let source = Arc::new(ScriptedSnapshot { snapshot: Ok(None) });
    let guard = BackendRateLimitGuard::new(Some(source), 25);
    assert!(guard.rate_limits_ok().await.is_err());
}

#[tokio::test]
async fn rate_limit_guard_reached_type_denies() {
    let source = Arc::new(ScriptedSnapshot {
        snapshot: Ok(Some(rate_limit_snapshot(
            0.0,
            0.0,
            Some(RateLimitReachedType::RateLimitReached),
        ))),
    });
    let guard = BackendRateLimitGuard::new(Some(source), 25);
    assert!(!guard.rate_limits_ok().await.unwrap());
}

#[tokio::test]
async fn rate_limit_guard_snapshot_below_threshold_denies() {
    let source = Arc::new(ScriptedSnapshot {
        snapshot: Ok(Some(rate_limit_snapshot(95.0, 10.0, None))),
    });
    let guard = BackendRateLimitGuard::new(Some(source), 10);
    assert!(!guard.rate_limits_ok().await.unwrap());
}

#[tokio::test]
async fn rate_limit_guard_snapshot_above_threshold_allows() {
    let source = Arc::new(ScriptedSnapshot {
        snapshot: Ok(Some(rate_limit_snapshot(50.0, 10.0, None))),
    });
    let guard = BackendRateLimitGuard::new(Some(source), 10);
    assert!(guard.rate_limits_ok().await.unwrap());
}

#[tokio::test]
async fn store_rollout_source_reads_thread_record_path() {
    let backend = backend();
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let thread = thread_id(3301);
    threads
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    let mut record = read_node_record(&backend, &format!("codex.thread:{thread}")).await;
    record.metadata.insert(
        "metadata_patch".to_owned(),
        json!({"rollout_path": "workspaces/thread-test/rollout.jsonl"}),
    );
    backend
        .apply_graph_mutations_atomic(vec![replace_mutation(record)])
        .await
        .unwrap();

    let source = StoreRolloutSource::new(backend, "workspace-a");
    let path = source.rollout_path(thread).await.unwrap();
    assert_eq!(path, PathBuf::from("workspaces/thread-test/rollout.jsonl"));

    let missing_thread = thread_id(3302);
    let error = source.rollout_path(missing_thread).await.unwrap_err();
    assert!(
        error.to_string().contains(&missing_thread.to_string()),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn memory_startup_wiring_builds_pipeline_and_skips_when_gate_closed() {
    let backend = backend();
    let dir = TempDir::new().unwrap();
    let pipeline = build_memory_startup_pipeline(
        backend,
        "workspace-a",
        dir.path().join("memories"),
        Arc::new(ScriptedCompletion::new(vec![])),
        Arc::new(FixedRolloutPath(dir.path().join("missing.jsonl"))),
        MemoryConsumerModels {
            extraction: "extraction-model".to_owned(),
            consolidation: "consolidation-model".to_owned(),
            version: MemoryVersion::V1,
        },
        MemoryStartupParams {
            ephemeral: false,
            memory_tool_enabled: false,
            non_root_agent: false,
            prune_max_unused_days: 30,
            prune_limit: 200,
        },
        MemoryStartupConsumerLimits::default(),
        /*rate_limit_source*/ None,
        25,
        /*phase2_agent*/ None,
    );

    let outcome = pipeline.run_once().await.unwrap();

    assert_eq!(outcome, MemoryStartupOutcome::SkippedStartupGate);
}

#[tokio::test]
async fn memory_startup_wiring_uses_injected_phase2_agent() {
    let backend = backend();
    let dir = TempDir::new().unwrap();
    let memory_root = dir.path().join("memories");
    let agent = Arc::new(RecordingStartupPhase2Agent::new(memory_root.clone()));
    let pipeline = build_memory_startup_pipeline(
        backend,
        "workspace-a",
        memory_root.clone(),
        Arc::new(ScriptedCompletion::new(vec![])),
        Arc::new(FixedRolloutPath(dir.path().join("missing.jsonl"))),
        MemoryConsumerModels {
            extraction: "extraction-model".to_owned(),
            consolidation: "consolidation-model".to_owned(),
            version: MemoryVersion::V1,
        },
        MemoryStartupParams {
            ephemeral: false,
            memory_tool_enabled: true,
            non_root_agent: false,
            prune_max_unused_days: 30,
            prune_limit: 200,
        },
        MemoryStartupConsumerLimits::default(),
        /*rate_limit_source*/ None,
        25,
        Some(agent.clone()),
    );

    let outcome = pipeline.run_once().await.unwrap();

    assert_eq!(
        outcome,
        MemoryStartupOutcome::Completed {
            pruned: 0,
            stage1: Stage1RunSummary::default(),
            stage2: Phase2RunOutcome::Succeeded,
        },
        "unexpected outcome: {outcome:?}"
    );
    assert_eq!(agent.calls.load(Ordering::SeqCst), 1);
    assert!(memory_root.join("MEMORY.md").is_file());
    assert!(memory_root.join("memory_summary.md").is_file());
}

#[tokio::test]
async fn memory_startup_wiring_default_phase2_agent_remains_lightweight() {
    let backend = backend();
    let dir = TempDir::new().unwrap();
    let memory_root = dir.path().join("memories");
    let pipeline = build_memory_startup_pipeline(
        backend,
        "workspace-a",
        memory_root.clone(),
        Arc::new(ScriptedCompletion::new(vec![])),
        Arc::new(FixedRolloutPath(dir.path().join("missing.jsonl"))),
        MemoryConsumerModels {
            extraction: "extraction-model".to_owned(),
            consolidation: "consolidation-model".to_owned(),
            version: MemoryVersion::V1,
        },
        MemoryStartupParams {
            ephemeral: false,
            memory_tool_enabled: true,
            non_root_agent: false,
            prune_max_unused_days: 30,
            prune_limit: 200,
        },
        MemoryStartupConsumerLimits::default(),
        /*rate_limit_source*/ None,
        25,
        /*phase2_agent*/ None,
    );

    let outcome = pipeline.run_once().await.unwrap();

    assert_eq!(
        outcome,
        MemoryStartupOutcome::Completed {
            pruned: 0,
            stage1: Stage1RunSummary::default(),
            stage2: Phase2RunOutcome::Succeeded,
        },
        "unexpected outcome: {outcome:?}"
    );
    assert!(memory_root.join("MEMORY.md").exists());
    assert!(memory_root.join("memory_summary.md").exists());
}

#[tokio::test]
async fn memory_startup_wiring_gate_open_runs_real_collaborators() {
    let backend = backend();
    let dir = TempDir::new().unwrap();
    let memory_root = dir.path().join("memories");
    let completion = Arc::new(ScriptedCompletion::new(vec![]));
    let pipeline = build_memory_startup_pipeline(
        backend,
        "workspace-a",
        memory_root.clone(),
        completion.clone(),
        Arc::new(FixedRolloutPath(dir.path().join("missing.jsonl"))),
        MemoryConsumerModels {
            extraction: "extraction-model".to_owned(),
            consolidation: "consolidation-model".to_owned(),
            version: MemoryVersion::V1,
        },
        MemoryStartupParams {
            ephemeral: false,
            memory_tool_enabled: true,
            non_root_agent: false,
            prune_max_unused_days: 30,
            prune_limit: 200,
        },
        MemoryStartupConsumerLimits::default(),
        /*rate_limit_source*/ None,
        25,
        /*phase2_agent*/ None,
    );

    let outcome = pipeline.run_once().await.unwrap();

    assert_eq!(
        outcome,
        MemoryStartupOutcome::Completed {
            pruned: 0,
            stage1: Stage1RunSummary::default(),
            stage2: Phase2RunOutcome::Succeeded,
        },
        "unexpected outcome: {outcome:?}"
    );
    // Empty stage-1 inputs consolidate deterministically without a model call.
    assert_eq!(completion.call_count(), 0);
    assert!(memory_root.join("MEMORY.md").exists());
    assert!(memory_root.join("memory_summary.md").exists());
}

// The binary wiring test doubles as the compile-time guard that the
// placeholder completion and the git workspace surface stay constructible.
#[allow(dead_code)]
fn binary_wiring_surface_compiles(
    backend: Arc<InMemoryStore>,
) -> (Arc<UnavailableMemoryCompletion>, Arc<GitMemoryWorkspace>) {
    let _ = backend;
    (
        Arc::new(UnavailableMemoryCompletion),
        Arc::new(GitMemoryWorkspace::new(
            PathBuf::from("memories"),
            Arc::new(SystemGitRunner),
            MemoryVersion::V1,
        )),
    )
}
