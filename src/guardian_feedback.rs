use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use anyhow::{Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use codex_protocol::ThreadId;
use codex_state::{
    GuardianReviewRecord, MAX_GUARDIAN_REVIEW_BYTES, MAX_GUARDIAN_REVIEW_RECORDS,
    MAX_GUARDIAN_REVIEW_RECORDS_PER_THREAD,
};
use kogwistar_store::{
    EventWriteStore, NamedProjectionWrite, NewEntityEvent, ProjectionWriteStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

const PROJECTION_KEY: &str = "guardian_state";

/// Kogwistar-backed mirror of the bounded `StateRuntime` guardian review
/// feedback surface. Insertion and eviction share one budget; the canonical
/// event log is append-only and retention is derived deterministically on
/// replay, so a stale or missing checkpoint never becomes a second source of
/// truth.
pub struct KogwistarGuardianFeedback<S> {
    store: Arc<S>,
    workspace_id: String,
    operation_lock: Arc<Mutex<()>>,
}

impl<S> Clone for KogwistarGuardianFeedback<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            workspace_id: self.workspace_id.clone(),
            operation_lock: Arc::clone(&self.operation_lock),
        }
    }
}

impl<S: EventWriteStore + ProjectionWriteStore + 'static> KogwistarGuardianFeedback<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            workspace_id: workspace_id.into(),
            operation_lock: Arc::new(Mutex::new(())),
        }
    }

    /// Retain opt-in evidence for a persisted actor; the reviewer need not
    /// remain alive. Enforces the upstream size guard, per-thread record cap,
    /// and global record/byte budgets.
    pub async fn record_guardian_review_failure(
        &self,
        record: &GuardianReviewRecord,
    ) -> Result<()> {
        ensure!(
            record.record.len() < MAX_GUARDIAN_REVIEW_BYTES,
            "Guardian feedback record exceeds its size limit"
        );
        let _guard = self.operation_lock.lock().await;
        let expected_checkpoint = self.checkpoint().await?;
        self.append(
            "review.append",
            serde_json::to_value(ReviewWire::from_record(record))?,
        )
        .await?;
        let latest_seq = self.store.latest_event_seq(&self.namespace()).await?;
        self.write_checkpoint(expected_checkpoint, latest_seq).await
    }

    /// Read the bounded retained history, oldest first.
    pub async fn list_guardian_review_records(&self) -> Result<Vec<GuardianReviewRecord>> {
        let mut records = self.replay().await?;
        apply_retention(&mut records);
        Ok(records.into_values().collect())
    }

    pub async fn checkpoint_seq(&self) -> Result<Option<i64>> {
        Ok(self
            .store
            .named_projection(&self.namespace(), PROJECTION_KEY)
            .await?
            .map(|projection| projection.last_authoritative_seq))
    }

    async fn replay(&self) -> Result<BTreeMap<String, GuardianReviewRecord>> {
        let mut records = BTreeMap::new();
        for event in self
            .store
            .replay_events(&self.namespace(), 0, usize::MAX)
            .await?
        {
            match event.op.as_str() {
                "review.append" => {
                    let wire: ReviewWire = serde_json::from_value(event.payload)?;
                    records.insert(
                        wire.id.clone(),
                        GuardianReviewRecord {
                            id: wire.id,
                            thread_id: ThreadId::from_string(&wire.thread_id)?,
                            record: STANDARD.decode(wire.record_base64)?,
                        },
                    );
                }
                operation => bail!("unknown guardian event operation {operation}"),
            }
        }
        Ok(records)
    }

    async fn append(&self, operation: &str, payload: Value) -> Result<()> {
        self.store
            .append_entity_event(
                &self.namespace(),
                NewEntityEvent {
                    event_id: Uuid::new_v4().to_string(),
                    entity_kind: "codex.guardian_review".to_owned(),
                    entity_id: self.workspace_id.clone(),
                    op: operation.to_owned(),
                    payload,
                },
            )
            .await?;
        Ok(())
    }

    async fn checkpoint(&self) -> Result<Option<(i64, i64)>> {
        Ok(self
            .store
            .named_projection(&self.namespace(), PROJECTION_KEY)
            .await?
            .map(|projection| {
                (
                    projection.last_authoritative_seq,
                    projection.last_materialized_seq,
                )
            }))
    }

    async fn write_checkpoint(
        &self,
        expected_checkpoint: Option<(i64, i64)>,
        event_seq: i64,
    ) -> Result<()> {
        let (expected_authoritative, expected_materialized) = expected_checkpoint
            .map_or((None, None), |(authoritative, materialized)| {
                (Some(authoritative), Some(materialized))
            });
        let updated = self
            .store
            .compare_and_swap_named_projection(
                &self.namespace(),
                PROJECTION_KEY,
                expected_authoritative,
                expected_materialized,
                NamedProjectionWrite {
                    payload: serde_json::from_value(json!({"last_seq": event_seq}))?,
                    last_authoritative_seq: event_seq,
                    last_materialized_seq: event_seq,
                    projection_schema_version: 1,
                    materialization_status: "materialized".to_owned(),
                },
            )
            .await?;
        if !updated {
            bail!("guardian projection changed concurrently");
        }
        Ok(())
    }

    fn namespace(&self) -> String {
        format!("codex.guardian:{}", self.workspace_id)
    }
}

/// Mirrors the upstream retention rule: keep the newest records per thread,
/// then evict older records once the global record count or the cumulative
/// byte budget (newest first) is exceeded.
fn apply_retention(records: &mut BTreeMap<String, GuardianReviewRecord>) {
    let mut by_thread: HashMap<String, Vec<String>> = HashMap::new();
    for (id, record) in records.iter() {
        by_thread
            .entry(record.thread_id.to_string())
            .or_default()
            .push(id.clone());
    }
    let mut evicted: BTreeSet<String> = BTreeSet::new();
    for ids in by_thread.values() {
        let mut sorted = ids.clone();
        sorted.sort();
        if sorted.len() > MAX_GUARDIAN_REVIEW_RECORDS_PER_THREAD {
            for id in sorted
                .iter()
                .take(sorted.len() - MAX_GUARDIAN_REVIEW_RECORDS_PER_THREAD)
            {
                evicted.insert(id.clone());
            }
        }
    }
    let mut ordered: Vec<&String> = records.keys().filter(|id| !evicted.contains(*id)).collect();
    ordered.sort_by(|left, right| right.cmp(left));
    let mut cumulative = 0_i64;
    for (index, id) in ordered.iter().enumerate() {
        let bytes = records
            .get(*id)
            .map_or(0, |record| record.record.len() as i64 + 1);
        cumulative += bytes;
        if index + 1 > MAX_GUARDIAN_REVIEW_RECORDS || cumulative > MAX_GUARDIAN_REVIEW_BYTES as i64
        {
            evicted.insert((*id).clone());
        }
    }
    for id in evicted {
        records.remove(&id);
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ReviewWire {
    id: String,
    thread_id: String,
    record_base64: String,
}

impl ReviewWire {
    fn from_record(record: &GuardianReviewRecord) -> Self {
        Self {
            id: record.id.clone(),
            thread_id: record.thread_id.to_string(),
            record_base64: STANDARD.encode(&record.record),
        }
    }
}
