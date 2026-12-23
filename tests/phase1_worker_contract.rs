mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use codex_protocol::ThreadId;
use codex_thread_store::ThreadStore;
use kogwistar_codex::{
    KogwistarMemoryJobs, KogwistarThreadStore, Phase1Worker, Stage1Extraction, Stage1Extractor,
    Stage1RunSummary, Stage1StartupClaim, Stage1WorkerParams,
};
use kogwistar_store::{
    GraphMutation, GraphMutationStore, GraphProjectionPageRead, GraphProjectionRead, GraphRecord,
    GraphScope, MetadataFilter,
};
use kogwistar_store_memory::InMemoryStore;
use serde_json::json;
use uuid::Uuid;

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

enum ExtractionBehavior {
    Success {
        raw_memory: Option<String>,
        rollout_summary: String,
        rollout_slug: Option<String>,
    },
    Fail(String),
}

struct FakeExtractor {
    calls: Mutex<Vec<ThreadId>>,
    behaviors: HashMap<String, ExtractionBehavior>,
    default: ExtractionBehavior,
}

impl FakeExtractor {
    fn new() -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            behaviors: HashMap::new(),
            default: ExtractionBehavior::Success {
                raw_memory: Some("raw memory".to_owned()),
                rollout_summary: "rollout summary".to_owned(),
                rollout_slug: None,
            },
        }
    }

    fn with_behavior(mut self, thread: ThreadId, behavior: ExtractionBehavior) -> Self {
        self.behaviors.insert(thread.to_string(), behavior);
        self
    }

    fn calls(&self) -> Vec<ThreadId> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl Stage1Extractor for FakeExtractor {
    async fn extract(&self, claim: &Stage1StartupClaim) -> Result<Stage1Extraction> {
        self.calls.lock().unwrap().push(claim.thread_id);
        match self
            .behaviors
            .get(&claim.thread_id.to_string())
            .unwrap_or(&self.default)
        {
            ExtractionBehavior::Fail(message) => Err(anyhow!(message.clone())),
            ExtractionBehavior::Success {
                raw_memory,
                rollout_summary,
                rollout_slug,
            } => Ok(Stage1Extraction {
                raw_memory: raw_memory.clone(),
                rollout_summary: rollout_summary.clone(),
                rollout_slug: rollout_slug.clone(),
            }),
        }
    }
}

#[tokio::test]
async fn phase1_worker_empty_startup_scan_skips_extractor() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let extractor = Arc::new(FakeExtractor::new());
    let worker = Phase1Worker::new(
        jobs.clone(),
        extractor.clone(),
        worker_params(thread_id(2090)),
    );

    // An empty workspace claims nothing and never reaches the extractor.
    let summary = worker.run_once().await.unwrap();
    assert_eq!(
        summary,
        Stage1RunSummary {
            claimed: 0,
            succeeded_with_output: 0,
            succeeded_no_output: 0,
            failed: 0,
        }
    );
    assert!(extractor.calls().is_empty());

    // The worker's own thread is excluded from the startup scan.
    let threads = KogwistarThreadStore::new(backend, "workspace-a");
    threads
        .create_thread(create_thread_params(thread_id(2090)))
        .await
        .unwrap();
    let summary = worker.run_once().await.unwrap();
    assert_eq!(summary.claimed, 0);
    assert!(extractor.calls().is_empty());
}

#[tokio::test]
async fn phase1_worker_extracts_and_finalizes_success_with_output() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let thread_new = thread_id(2101);
    let thread_old = thread_id(2100);
    let start = Utc::now().timestamp();
    threads
        .create_thread(create_thread_params(thread_new))
        .await
        .unwrap();
    threads
        .create_thread(create_thread_params(thread_old))
        .await
        .unwrap();
    let old_updated = Utc::now() - Duration::hours(2);
    rewind_thread_updated_at(&backend, thread_old, old_updated).await;
    let old_source = old_updated.timestamp();

    let extractor = Arc::new(FakeExtractor::new());
    let worker = Phase1Worker::new(
        jobs.clone(),
        extractor.clone(),
        worker_params(thread_id(2099)),
    );
    let summary = worker.run_once().await.unwrap();
    assert_eq!(
        summary,
        Stage1RunSummary {
            claimed: 2,
            succeeded_with_output: 2,
            succeeded_no_output: 0,
            failed: 0,
        }
    );
    // Startup claims run newest-idle-thread first.
    assert_eq!(extractor.calls(), vec![thread_new, thread_old]);

    for (thread, expected_source) in [(thread_new, None), (thread_old, Some(old_source))] {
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
            .expect("output must exist");
        assert_eq!(output.raw_memory, "raw memory");
        assert_eq!(output.rollout_summary, "rollout summary");
        match expected_source {
            Some(expected) => assert_eq!(output.source_updated_at, expected),
            None => assert!(
                output.source_updated_at >= start
                    && output.source_updated_at <= Utc::now().timestamp()
            ),
        }
    }
}

#[tokio::test]
async fn phase1_worker_no_output_failure_and_empty_raw_paths() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let no_output = thread_id(2110);
    let failing = thread_id(2111);
    let full = thread_id(2112);
    let empty_raw = thread_id(2113);
    for thread in [no_output, failing, full, empty_raw] {
        threads
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
    }

    let extractor = Arc::new(
        FakeExtractor::new()
            .with_behavior(
                no_output,
                ExtractionBehavior::Success {
                    raw_memory: Some(String::new()),
                    rollout_summary: "summary".to_owned(),
                    rollout_slug: None,
                },
            )
            .with_behavior(failing, ExtractionBehavior::Fail("boom".to_owned()))
            .with_behavior(
                empty_raw,
                ExtractionBehavior::Success {
                    raw_memory: None,
                    rollout_summary: "summary".to_owned(),
                    rollout_slug: None,
                },
            ),
    );
    let worker = Phase1Worker::new(jobs.clone(), extractor, worker_params(thread_id(2109)));
    let summary = worker.run_once().await.unwrap();
    assert_eq!(
        summary,
        Stage1RunSummary {
            claimed: 4,
            succeeded_with_output: 2,
            succeeded_no_output: 1,
            failed: 1,
        }
    );

    // An empty raw memory finalizes as no-output without an output row.
    let job = jobs.get_stage1_job(no_output).await.unwrap().unwrap();
    assert_eq!(job.status, "done");
    assert!(jobs.get_stage1_output(no_output).await.unwrap().is_none());

    // An extraction failure records the vendor reason and spends one retry.
    let job = jobs.get_stage1_job(failing).await.unwrap().unwrap();
    assert_eq!(job.status, "error");
    assert!(
        job.last_error
            .as_deref()
            .is_some_and(|error| error.contains("boom"))
    );
    assert!(job.retry_at.is_some());
    assert_eq!(job.retry_remaining, 2);

    // A full extraction persists the output row.
    let job = jobs.get_stage1_job(full).await.unwrap().unwrap();
    assert_eq!(job.status, "done");
    let output = jobs.get_stage1_output(full).await.unwrap().unwrap();
    assert_eq!(output.raw_memory, "raw memory");

    // A missing raw memory still succeeds with an empty stored value.
    let job = jobs.get_stage1_job(empty_raw).await.unwrap().unwrap();
    assert_eq!(job.status, "done");
    let output = jobs.get_stage1_output(empty_raw).await.unwrap().unwrap();
    assert_eq!(output.raw_memory, "");
}

#[tokio::test]
async fn phase1_worker_retry_backoff_blocks_immediate_reclaim() {
    let backend = backend();
    let jobs = KogwistarMemoryJobs::new(backend.clone(), "workspace-a");
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let thread = thread_id(2120);
    threads
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();

    let extractor = Arc::new(
        FakeExtractor::new().with_behavior(thread, ExtractionBehavior::Fail("boom".to_owned())),
    );
    let worker = Phase1Worker::new(
        jobs.clone(),
        extractor.clone(),
        worker_params(thread_id(2119)),
    );
    let summary = worker.run_once().await.unwrap();
    assert_eq!(
        summary,
        Stage1RunSummary {
            claimed: 1,
            succeeded_with_output: 0,
            succeeded_no_output: 0,
            failed: 1,
        }
    );
    let job = jobs.get_stage1_job(thread).await.unwrap().unwrap();
    assert_eq!(job.status, "error");
    assert_eq!(job.retry_remaining, 2);

    // The retry backoff window blocks the next startup scan from reclaiming.
    let summary = worker.run_once().await.unwrap();
    assert_eq!(
        summary,
        Stage1RunSummary {
            claimed: 0,
            succeeded_with_output: 0,
            succeeded_no_output: 0,
            failed: 0,
        }
    );
    assert_eq!(extractor.calls().len(), 1);
    let job = jobs.get_stage1_job(thread).await.unwrap().unwrap();
    assert_eq!(job.status, "error");
    assert_eq!(job.retry_remaining, 2);
    assert!(
        job.last_error
            .as_deref()
            .is_some_and(|error| error.contains("boom"))
    );
}
