use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use codex_state::{LogEntry, LogQuery, LogRow};
use kogwistar_store::{
    EventWriteStore, NamedProjectionWrite, NewEntityEvent, ProjectionWriteStore,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;
use tokio::sync::watch;
use uuid::Uuid;

const PROJECTION_KEY: &str = "log_state";
const PARTITION_BYTES: i64 = 10 * 1024 * 1024;
const PARTITION_ROWS: usize = 1_000;

/// Read-only feedback-log source for a previous Codex log directory.
/// Mirrors `StateRuntime::query_legacy_feedback_logs_for_threads`, which
/// reads the legacy SQLite log database without creating or migrating it.
#[async_trait]
pub trait LegacyFeedbackLogSource: Send + Sync {
    async fn legacy_feedback_logs(&self, thread_ids: &[&str]) -> Result<Vec<u8>>;
}

pub struct KogwistarLogStore<S> {
    store: Arc<S>,
    workspace_id: String,
    operation_lock: Arc<Mutex<()>>,
    legacy_source: Option<Arc<dyn LegacyFeedbackLogSource>>,
}

impl<S> Clone for KogwistarLogStore<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            workspace_id: self.workspace_id.clone(),
            operation_lock: Arc::clone(&self.operation_lock),
            legacy_source: self.legacy_source.clone(),
        }
    }
}

impl<S: EventWriteStore + ProjectionWriteStore + 'static> KogwistarLogStore<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            workspace_id: workspace_id.into(),
            operation_lock: Arc::new(Mutex::new(())),
            legacy_source: None,
        }
    }

    pub fn with_legacy_source(mut self, source: Arc<dyn LegacyFeedbackLogSource>) -> Self {
        self.legacy_source = Some(source);
        self
    }

    pub async fn insert_log(&self, entry: &LogEntry) -> Result<()> {
        self.insert_logs(std::slice::from_ref(entry)).await
    }

    pub async fn insert_logs(&self, entries: &[LogEntry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let _guard = self.operation_lock.lock().await;
        let expected_checkpoint = self.checkpoint().await?;
        for entry in entries {
            self.append(
                "log.append",
                serde_json::to_value(LogEntryWire::from_entry(entry))?,
            )
            .await?;
        }
        let prunes = pruned_partitions(self.replay().await?);
        for prune in prunes {
            self.append("log.prune", serde_json::to_value(prune)?)
                .await?;
        }
        let latest_seq = self.store.latest_event_seq(&self.namespace()).await?;
        self.write_checkpoint(expected_checkpoint, latest_seq).await
    }

    pub async fn prune_logs(&self) -> Result<usize> {
        let _guard = self.operation_lock.lock().await;
        let expected_checkpoint = self.checkpoint().await?;
        let prunes = pruned_partitions(self.replay().await?);
        let prune_count = prunes.len();
        for prune in prunes {
            self.append("log.prune", serde_json::to_value(prune)?)
                .await?;
        }
        let latest_seq = self.store.latest_event_seq(&self.namespace()).await?;
        self.write_checkpoint(expected_checkpoint, latest_seq)
            .await?;
        Ok(prune_count)
    }

    pub async fn query_logs(&self, query: &LogQuery) -> Result<Vec<LogRow>> {
        let mut logs = self
            .replay()
            .await?
            .into_iter()
            .filter(|row| matches_query(row, query))
            .collect::<Vec<_>>();
        logs.sort_by_key(|row| row.id);
        if query.descending {
            logs.reverse();
        }
        if let Some(limit) = query.limit {
            logs.truncate(limit);
        }
        Ok(logs.into_iter().map(|row| row.row).collect())
    }

    pub async fn max_log_id(&self, query: &LogQuery) -> Result<i64> {
        Ok(self
            .replay()
            .await?
            .into_iter()
            .filter(|row| matches_query(row, query))
            .map(|row| row.id)
            .max()
            .unwrap_or(0))
    }

    pub async fn query_feedback_logs_for_threads(&self, thread_ids: &[&str]) -> Result<Vec<u8>> {
        let logs = self.replay().await?;
        let requested = thread_ids.iter().copied().collect::<BTreeSet<_>>();
        let latest_processes = requested
            .iter()
            .filter_map(|thread_id| {
                logs.iter()
                    .filter(|row| {
                        row.thread_id.as_deref() == Some(*thread_id) && row.process_uuid.is_some()
                    })
                    .max_by_key(|row| (row.ts, row.ts_nanos, row.id))
                    .and_then(|row| row.process_uuid.clone())
            })
            .collect::<BTreeSet<_>>();
        let mut rows = logs
            .into_iter()
            .filter(|row| {
                row.message.is_some()
                    && (row
                        .thread_id
                        .as_deref()
                        .is_some_and(|thread_id| requested.contains(thread_id))
                        || row.thread_id.is_none()
                            && row
                                .process_uuid
                                .as_ref()
                                .is_some_and(|process| latest_processes.contains(process)))
            })
            .collect::<Vec<_>>();
        rows.sort_by_key(|row| (row.ts, row.ts_nanos, row.id));
        let mut lines = Vec::new();
        let mut content_bytes = 0i64;
        let mut formatted_bytes = 0usize;
        for row in rows.into_iter().rev() {
            content_bytes += row.estimated_bytes;
            if content_bytes > PARTITION_BYTES {
                break;
            }
            let line = format_feedback_log_line(&row);
            if formatted_bytes.saturating_add(line.len()) > PARTITION_BYTES as usize {
                break;
            }
            formatted_bytes += line.len();
            lines.push(line);
        }
        lines.reverse();
        Ok(lines.join("").into_bytes())
    }

    pub async fn query_feedback_logs(&self, thread_id: &str) -> Result<Vec<u8>> {
        self.query_feedback_logs_for_threads(&[thread_id]).await
    }

    pub async fn query_legacy_feedback_logs_for_threads(
        &self,
        thread_ids: &[&str],
    ) -> Result<Vec<u8>> {
        if thread_ids.is_empty() {
            return Ok(Vec::new());
        }
        match &self.legacy_source {
            Some(source) => source.legacy_feedback_logs(thread_ids).await,
            None => Ok(Vec::new()),
        }
    }

    pub async fn checkpoint_seq(&self) -> Result<Option<i64>> {
        Ok(self
            .store
            .named_projection(&self.namespace(), PROJECTION_KEY)
            .await?
            .map(|projection| projection.last_authoritative_seq))
    }

    pub async fn rebuild_log_projection(&self) -> Result<()> {
        let _guard = self.operation_lock.lock().await;
        let expected_checkpoint = self.checkpoint().await?;
        let latest_seq = self.store.latest_event_seq(&self.namespace()).await?;
        self.write_checkpoint(expected_checkpoint, latest_seq).await
    }

    async fn replay(&self) -> Result<Vec<StoredLogRow>> {
        let mut rows = BTreeMap::<i64, StoredLogRow>::new();
        for event in self
            .store
            .replay_events(&self.namespace(), 0, usize::MAX)
            .await?
        {
            match event.op.as_str() {
                "log.append" => {
                    let row: LogEntryWire = serde_json::from_value(event.payload)?;
                    rows.insert(event.seq, row.into_row(event.seq));
                }
                "log.prune" => {
                    let prune: LogPruneWire = serde_json::from_value(event.payload)?;
                    rows.retain(|_, row| row.id > prune.through_id || !prune.matches(row));
                }
                operation => bail!("unknown log event operation {operation}"),
            }
        }
        Ok(rows.into_values().collect())
    }

    async fn append(&self, operation: &str, payload: Value) -> Result<()> {
        self.store
            .append_entity_event(
                &self.namespace(),
                NewEntityEvent {
                    event_id: Uuid::new_v4().to_string(),
                    entity_kind: "codex.log".to_owned(),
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
                    payload: serde_json::from_value(serde_json::json!({"last_seq": event_seq}))?,
                    last_authoritative_seq: event_seq,
                    last_materialized_seq: event_seq,
                    projection_schema_version: 1,
                    materialization_status: "materialized".to_owned(),
                },
            )
            .await?;
        if !updated {
            bail!("log projection changed concurrently");
        }
        Ok(())
    }

    fn namespace(&self) -> String {
        format!("codex.logs:{}", self.workspace_id)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LogEntryWire {
    ts: i64,
    ts_nanos: i64,
    level: String,
    target: String,
    message: Option<String>,
    thread_id: Option<String>,
    process_uuid: Option<String>,
    module_path: Option<String>,
    file: Option<String>,
    line: Option<i64>,
    estimated_bytes: i64,
}

impl LogEntryWire {
    fn from_entry(entry: &LogEntry) -> Self {
        let message = entry.feedback_log_body.clone().or(entry.message.clone());
        let estimated_bytes = message.as_ref().map_or(0, String::len) as i64
            + entry.level.len() as i64
            + entry.target.len() as i64
            + entry.module_path.as_ref().map_or(0, String::len) as i64
            + entry.file.as_ref().map_or(0, String::len) as i64;
        Self {
            ts: entry.ts,
            ts_nanos: entry.ts_nanos,
            level: entry.level.clone(),
            target: entry.target.clone(),
            message,
            thread_id: entry.thread_id.clone(),
            process_uuid: entry.process_uuid.clone(),
            module_path: entry.module_path.clone(),
            file: entry.file.clone(),
            line: entry.line,
            estimated_bytes,
        }
    }

    fn into_row(self, id: i64) -> StoredLogRow {
        let row = LogRow {
            id,
            ts: self.ts,
            ts_nanos: self.ts_nanos,
            level: self.level,
            target: self.target,
            message: self.message,
            thread_id: self.thread_id,
            process_uuid: self.process_uuid,
            file: self.file,
            line: self.line,
        };
        StoredLogRow {
            row,
            module_path: self.module_path,
            estimated_bytes: self.estimated_bytes,
        }
    }
}

struct StoredLogRow {
    row: LogRow,
    module_path: Option<String>,
    estimated_bytes: i64,
}

impl Deref for StoredLogRow {
    type Target = LogRow;

    fn deref(&self) -> &Self::Target {
        &self.row
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LogPruneWire {
    partition_kind: String,
    partition_key: Option<String>,
    through_id: i64,
}

impl LogPruneWire {
    fn matches(&self, row: &LogRow) -> bool {
        match self.partition_kind.as_str() {
            "thread" => row.thread_id == self.partition_key,
            "process" => row.thread_id.is_none() && row.process_uuid == self.partition_key,
            _ => false,
        }
    }
}

fn pruned_partitions(rows: Vec<StoredLogRow>) -> Vec<LogPruneWire> {
    let mut partitions = BTreeMap::<(String, Option<String>), Vec<StoredLogRow>>::new();
    for row in rows {
        let (kind, key) = if row.thread_id.is_some() {
            ("thread", row.thread_id.clone())
        } else {
            ("process", row.process_uuid.clone())
        };
        partitions
            .entry((kind.to_owned(), key))
            .or_default()
            .push(row);
    }
    let mut prunes = Vec::new();
    for ((kind, key), mut rows) in partitions {
        rows.sort_by_key(|row| row.id);
        let mut retained = BTreeSet::new();
        let mut bytes = 0i64;
        for row in rows.iter().rev() {
            if retained.len() >= PARTITION_ROWS || bytes + row.estimated_bytes > PARTITION_BYTES {
                break;
            }
            bytes += row.estimated_bytes;
            retained.insert(row.id);
        }
        if let Some(through_id) = rows
            .iter()
            .filter(|row| !retained.contains(&row.id))
            .map(|row| row.id)
            .max()
        {
            prunes.push(LogPruneWire {
                partition_kind: kind.to_owned(),
                partition_key: key,
                through_id,
            });
        }
    }
    prunes
}

fn matches_query(row: &StoredLogRow, query: &LogQuery) -> bool {
    if !query.levels_upper.is_empty()
        && !query
            .levels_upper
            .iter()
            .any(|level| level == &row.level.to_uppercase())
    {
        return false;
    }
    if query.from_ts.is_some_and(|from| row.ts < from)
        || query.to_ts.is_some_and(|to| row.ts > to)
        || query.after_id.is_some_and(|after| row.id <= after)
    {
        return false;
    }
    if !query.module_like.is_empty()
        && !query.module_like.iter().any(|filter| {
            row.module_path
                .as_deref()
                .is_some_and(|module| module.contains(filter))
        })
    {
        return false;
    }
    if !query.file_like.is_empty()
        && !query.file_like.iter().any(|filter| {
            row.file
                .as_deref()
                .is_some_and(|file| file.contains(filter))
        })
    {
        return false;
    }
    if (!query.thread_ids.is_empty() || query.include_threadless)
        && !query
            .thread_ids
            .iter()
            .any(|thread_id| row.thread_id.as_deref() == Some(thread_id))
        && !(query.include_threadless && row.thread_id.is_none())
    {
        return false;
    }
    if query
        .search
        .as_ref()
        .is_some_and(|search| !row.message.as_deref().unwrap_or_default().contains(search))
    {
        return false;
    }
    true
}

fn format_feedback_log_line(row: &LogRow) -> String {
    let nanos = u32::try_from(row.ts_nanos).unwrap_or(0);
    let timestamp = match DateTime::<Utc>::from_timestamp(row.ts, nanos) {
        Some(datetime) => datetime.to_rfc3339_opts(SecondsFormat::Micros, true),
        None => format!("{}.{:09}Z", row.ts, row.ts_nanos),
    };
    let mut line = format!(
        "{timestamp} {:>5} {}",
        row.level,
        row.message.as_deref().unwrap_or_default()
    );
    if !line.ends_with('\n') {
        line.push('\n');
    }
    line
}

/// Background ownership for idempotent log maintenance. Replaces the
/// concrete `SqliteReclamationWorker` lifecycle inside `StateRuntime`: the
/// scheduler repeatedly runs the same pruning and projection rebuild that an
/// external operator could invoke manually, and `close` deterministically
/// stops it.
pub struct KogwistarLogMaintenance<S> {
    logs: Arc<KogwistarLogStore<S>>,
    interval: Duration,
}

impl<S: EventWriteStore + ProjectionWriteStore + Send + Sync + 'static> KogwistarLogMaintenance<S> {
    pub fn new(logs: Arc<KogwistarLogStore<S>>, interval: Duration) -> Self {
        Self { logs, interval }
    }

    /// One maintenance pass: prune over-budget partitions, then rebuild the
    /// projection checkpoint. Both steps are idempotent.
    pub async fn run_once(&self) -> Result<usize> {
        let pruned = self.logs.prune_logs().await?;
        self.logs.rebuild_log_projection().await?;
        Ok(pruned)
    }

    pub fn spawn(self) -> KogwistarMaintenanceHandle {
        let (shutdown_send, mut shutdown_recv) = watch::channel(false);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(self.interval) => {
                        let _ = self.run_once().await;
                    }
                    _ = shutdown_recv.changed() => break,
                }
            }
        });
        KogwistarMaintenanceHandle {
            shutdown: shutdown_send,
            task: Some(task),
        }
    }
}

pub struct KogwistarMaintenanceHandle {
    shutdown: watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl KogwistarMaintenanceHandle {
    /// Signal the scheduler to stop and wait for the background task to exit.
    pub async fn close(mut self) {
        let _ = self.shutdown.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for KogwistarMaintenanceHandle {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
        self.task = None;
    }
}
