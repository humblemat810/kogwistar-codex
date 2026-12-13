use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use codex_protocol::ThreadId;
use codex_thread_store::{
    MAX_QUEUE_ITEMS, QueueStore, QueuedUserSubmissionRecord, ThreadStoreError, ThreadStoreFuture,
};
use kogwistar_store::{GraphMutation, GraphMutationStore, GraphRecord, GraphScope, StoreError};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::store::{NODES_TABLE, is_tombstoned, metadata, mutation, read_records, scope};

const GLOBAL_REVISION_KIND: &str = "codex.queue_revision";
const THREAD_STATE_KIND: &str = "codex.queue_state";
const QUEUE_ITEM_KIND: &str = "codex.queue_item";
const GLOBAL_REVISION_ID: &str = "codex.queue_revision:global";

pub struct KogwistarQueueStore<S> {
    store: Arc<S>,
    scope: GraphScope,
    operation_lock: Arc<Mutex<()>>,
}

impl<S> Clone for KogwistarQueueStore<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            scope: self.scope.clone(),
            operation_lock: Arc::clone(&self.operation_lock),
        }
    }
}

impl<S> KogwistarQueueStore<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            scope: scope(&workspace_id.into()),
            operation_lock: Arc::new(Mutex::new(())),
        }
    }
}

impl<S: GraphMutationStore> KogwistarQueueStore<S> {
    async fn snapshot(&self) -> Result<QueueSnapshot, ThreadStoreError> {
        let records = read_records(self.store.as_ref(), &self.scope, NODES_TABLE, None)
            .await
            .map_err(internal_error)?;
        let mut snapshot = QueueSnapshot::default();
        for record in records.into_iter().filter(|record| !is_tombstoned(record)) {
            match string_metadata(&record, "codex_kind").as_deref() {
                Some(GLOBAL_REVISION_KIND) => {
                    snapshot.global_revision = integer_metadata(&record, "revision");
                }
                Some(THREAD_STATE_KIND) => {
                    let Some(thread_id) = string_metadata(&record, "thread_id") else {
                        return Err(corrupt_record(&record, "thread_id"));
                    };
                    snapshot.threads.entry(thread_id).or_default().revision =
                        integer_metadata(&record, "revision");
                }
                Some(QUEUE_ITEM_KIND) => {
                    let thread_id = required_string_metadata(&record, "thread_id")?;
                    let item_id = required_string_metadata(&record, "item_id")?;
                    let payload = required_string_metadata(&record, "payload")?;
                    let position = integer_metadata(&record, "position");
                    snapshot
                        .threads
                        .entry(thread_id)
                        .or_default()
                        .items
                        .push(QueueEntry {
                            item_id,
                            payload,
                            position,
                        });
                }
                _ => {}
            }
        }
        for thread in snapshot.threads.values_mut() {
            thread.items.sort_by(|left, right| {
                left.position
                    .cmp(&right.position)
                    .then(left.item_id.cmp(&right.item_id))
            });
        }
        Ok(snapshot)
    }

    async fn apply(&self, mutations: Vec<GraphMutation>) -> Result<(), ThreadStoreError> {
        self.store
            .apply_graph_mutations_atomic(mutations)
            .await
            .map_err(internal_error)?;
        Ok(())
    }
}

impl<S: GraphMutationStore> QueueStore for KogwistarQueueStore<S> {
    fn change_version(&self) -> ThreadStoreFuture<'_, i64> {
        Box::pin(async move { Ok(self.snapshot().await?.global_revision) })
    }

    fn changes_since<'a>(
        &'a self,
        revision: i64,
        thread_ids: &'a [ThreadId],
    ) -> ThreadStoreFuture<'a, Vec<(ThreadId, i64)>> {
        Box::pin(async move {
            let requested = thread_ids
                .iter()
                .map(ToString::to_string)
                .collect::<BTreeSet<_>>();
            let snapshot = self.snapshot().await?;
            let mut changed = snapshot
                .threads
                .into_iter()
                .filter(|(thread_id, state)| {
                    requested.contains(thread_id) && state.revision > revision
                })
                .map(|(thread_id, state)| {
                    ThreadId::from_string(&thread_id)
                        .map(|parsed| (parsed, state.revision))
                        .map_err(|error| ThreadStoreError::Internal {
                            message: format!("invalid queued thread id {thread_id}: {error}"),
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;
            changed.sort_by(|left, right| {
                left.1
                    .cmp(&right.1)
                    .then_with(|| left.0.to_string().cmp(&right.0.to_string()))
            });
            Ok(changed)
        })
    }

    fn enqueue(
        &self,
        thread_id: ThreadId,
        payload: String,
    ) -> ThreadStoreFuture<'_, QueuedUserSubmissionRecord> {
        Box::pin(async move {
            let _guard = self.operation_lock.lock().await;
            let snapshot = self.snapshot().await?;
            let thread_key = thread_id.to_string();
            let thread = snapshot
                .threads
                .get(&thread_key)
                .cloned()
                .unwrap_or_default();
            if thread.items.len() >= MAX_QUEUE_ITEMS {
                return Err(ThreadStoreError::InvalidRequest {
                    message: format!(
                        "queue cannot contain more than {MAX_QUEUE_ITEMS} submissions"
                    ),
                });
            }
            let position = thread
                .items
                .last()
                .map_or(0, |entry| entry.position.saturating_add(1));
            let item_id = Uuid::now_v7().to_string();
            let revision = snapshot.global_revision.saturating_add(1);
            self.apply(vec![
                mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    queue_item_record(thread_id, &item_id, &payload, position),
                ),
                mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    queue_state_record(thread_id, revision),
                ),
                mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    global_revision_record(revision),
                ),
            ])
            .await?;
            Ok(QueuedUserSubmissionRecord {
                id: item_id,
                thread_id,
                payload,
            })
        })
    }

    fn list_page(
        &self,
        thread_id: ThreadId,
        offset: usize,
        limit: usize,
    ) -> ThreadStoreFuture<'_, Vec<QueuedUserSubmissionRecord>> {
        Box::pin(async move {
            let snapshot = self.snapshot().await?;
            Ok(snapshot
                .threads
                .get(&thread_id.to_string())
                .into_iter()
                .flat_map(|thread| thread.items.iter())
                .skip(offset)
                .take(limit)
                .map(|entry| QueuedUserSubmissionRecord {
                    id: entry.item_id.clone(),
                    thread_id,
                    payload: entry.payload.clone(),
                })
                .collect())
        })
    }

    fn update(
        &self,
        thread_id: ThreadId,
        item_id: String,
        payload: String,
    ) -> ThreadStoreFuture<'_, Option<QueuedUserSubmissionRecord>> {
        Box::pin(async move {
            let _guard = self.operation_lock.lock().await;
            let snapshot = self.snapshot().await?;
            let thread_key = thread_id.to_string();
            let Some(thread) = snapshot.threads.get(&thread_key) else {
                return Ok(None);
            };
            let Some(existing) = thread.items.iter().find(|entry| entry.item_id == item_id) else {
                return Ok(None);
            };
            let revision = snapshot.global_revision.saturating_add(1);
            self.apply(vec![
                mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    queue_item_record(thread_id, &item_id, &payload, existing.position),
                ),
                mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    queue_state_record(thread_id, revision),
                ),
                mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    global_revision_record(revision),
                ),
            ])
            .await?;
            Ok(Some(QueuedUserSubmissionRecord {
                id: item_id,
                thread_id,
                payload,
            }))
        })
    }

    fn delete(&self, thread_id: ThreadId, item_id: String) -> ThreadStoreFuture<'_, bool> {
        Box::pin(async move {
            let _guard = self.operation_lock.lock().await;
            let snapshot = self.snapshot().await?;
            let thread_key = thread_id.to_string();
            let Some(thread) = snapshot.threads.get(&thread_key) else {
                return Ok(false);
            };
            let Some(existing) = thread.items.iter().find(|entry| entry.item_id == item_id) else {
                return Ok(false);
            };
            let revision = snapshot.global_revision.saturating_add(1);
            let mut tombstone =
                queue_item_record(thread_id, &item_id, &existing.payload, existing.position);
            tombstone.metadata.insert(
                "lifecycle_status".to_owned(),
                Value::String("tombstoned".to_owned()),
            );
            self.apply(vec![
                mutation(&self.scope, "node", "TOMBSTONE", tombstone),
                mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    queue_state_record(thread_id, revision),
                ),
                mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    global_revision_record(revision),
                ),
            ])
            .await?;
            Ok(true)
        })
    }

    fn reorder(&self, thread_id: ThreadId, item_ids: Vec<String>) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            let _guard = self.operation_lock.lock().await;
            let snapshot = self.snapshot().await?;
            let thread_key = thread_id.to_string();
            let thread = snapshot
                .threads
                .get(&thread_key)
                .cloned()
                .unwrap_or_default();
            let mut expected = thread
                .items
                .iter()
                .map(|entry| entry.item_id.clone())
                .collect::<Vec<_>>();
            let mut requested = item_ids.clone();
            expected.sort();
            requested.sort();
            if expected != requested {
                return Err(ThreadStoreError::InvalidRequest {
                    message: "queue reorder must include every queued submission exactly once"
                        .to_owned(),
                });
            }
            if item_ids.is_empty() {
                return Ok(());
            }
            let revision = snapshot.global_revision.saturating_add(1);
            let first_position = thread
                .items
                .last()
                .map_or(0, |entry| entry.position.saturating_add(1));
            let mut mutations = Vec::with_capacity(item_ids.len() + 2);
            for (index, item_id) in item_ids.iter().enumerate() {
                let existing = thread
                    .items
                    .iter()
                    .find(|entry| &entry.item_id == item_id)
                    .ok_or_else(|| ThreadStoreError::Internal {
                        message: "queue changed during reorder".to_owned(),
                    })?;
                mutations.push(mutation(
                    &self.scope,
                    "node",
                    "REPLACE",
                    queue_item_record(
                        thread_id,
                        item_id,
                        &existing.payload,
                        first_position.saturating_add(index as i64),
                    ),
                ));
            }
            mutations.push(mutation(
                &self.scope,
                "node",
                "REPLACE",
                queue_state_record(thread_id, revision),
            ));
            mutations.push(mutation(
                &self.scope,
                "node",
                "REPLACE",
                global_revision_record(revision),
            ));
            self.apply(mutations).await
        })
    }
}

#[derive(Default)]
struct QueueSnapshot {
    global_revision: i64,
    threads: BTreeMap<String, ThreadQueue>,
}

#[derive(Clone, Default)]
struct ThreadQueue {
    revision: i64,
    items: Vec<QueueEntry>,
}

#[derive(Clone)]
struct QueueEntry {
    item_id: String,
    payload: String,
    position: i64,
}

fn queue_item_record(
    thread_id: ThreadId,
    item_id: &str,
    payload: &str,
    position: i64,
) -> GraphRecord {
    GraphRecord {
        id: format!("codex.queue_item:{thread_id}:{item_id}"),
        document: None,
        metadata: metadata([
            ("codex_kind".to_owned(), json!(QUEUE_ITEM_KIND)),
            ("thread_id".to_owned(), json!(thread_id.to_string())),
            ("item_id".to_owned(), json!(item_id)),
            ("payload".to_owned(), json!(payload)),
            ("position".to_owned(), json!(position)),
        ]),
        embedding: None,
    }
}

fn queue_state_record(thread_id: ThreadId, revision: i64) -> GraphRecord {
    GraphRecord {
        id: format!("codex.queue_state:{thread_id}"),
        document: None,
        metadata: metadata([
            ("codex_kind".to_owned(), json!(THREAD_STATE_KIND)),
            ("thread_id".to_owned(), json!(thread_id.to_string())),
            ("revision".to_owned(), json!(revision)),
        ]),
        embedding: None,
    }
}

fn global_revision_record(revision: i64) -> GraphRecord {
    GraphRecord {
        id: GLOBAL_REVISION_ID.to_owned(),
        document: None,
        metadata: metadata([
            ("codex_kind".to_owned(), json!(GLOBAL_REVISION_KIND)),
            ("revision".to_owned(), json!(revision)),
        ]),
        embedding: None,
    }
}

fn string_metadata(record: &GraphRecord, key: &str) -> Option<String> {
    record
        .metadata
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn required_string_metadata(record: &GraphRecord, key: &str) -> Result<String, ThreadStoreError> {
    string_metadata(record, key).ok_or_else(|| corrupt_record(record, key))
}

fn integer_metadata(record: &GraphRecord, key: &str) -> i64 {
    record
        .metadata
        .get(key)
        .and_then(Value::as_i64)
        .unwrap_or_default()
}

fn corrupt_record(record: &GraphRecord, key: &str) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: format!("graph record {} is missing valid {key}", record.id),
    }
}

fn internal_error(error: StoreError) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: error.to_string(),
    }
}
