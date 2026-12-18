use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Result, anyhow, bail};
use codex_protocol::ThreadId;
use codex_state::{ReadStateOperation, ReadStateUpdate, ThreadReadState};
use kogwistar_store::{
    EventWriteStore, GraphMutationStore, NamedProjectionWrite, NewEntityEvent, ProjectionWriteStore,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::store::{NODES_TABLE, is_tombstoned, read_records, scope};

const PROJECTION_KEY: &str = "read_state";

pub struct KogwistarReadStateStore<S> {
    store: Arc<S>,
    workspace_id: String,
    operation_lock: Arc<Mutex<()>>,
}

impl<S> Clone for KogwistarReadStateStore<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            workspace_id: self.workspace_id.clone(),
            operation_lock: Arc::clone(&self.operation_lock),
        }
    }
}

impl<S: EventWriteStore + ProjectionWriteStore + GraphMutationStore + 'static>
    KogwistarReadStateStore<S>
{
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            workspace_id: workspace_id.into(),
            operation_lock: Arc::new(Mutex::new(())),
        }
    }

    pub async fn thread_read_states(
        &self,
        ids: &[ThreadId],
    ) -> Result<HashMap<ThreadId, ThreadReadState>> {
        let mut states = HashMap::new();
        for thread_id in ids {
            if self.thread_exists(*thread_id).await? {
                states.insert(
                    *thread_id,
                    self.recover(*thread_id).await?.state.into_view(),
                );
            }
        }
        Ok(states)
    }

    pub async fn publish_thread_attention(
        &self,
        thread_id: ThreadId,
        turn_id: &str,
    ) -> Result<bool> {
        if !self.thread_exists(thread_id).await? {
            return Ok(false);
        }
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover(thread_id).await?;
        if recovery.state.last_published_turn.as_deref() == Some(turn_id) {
            return Ok(false);
        }
        let state = ReadStateWire {
            first_unread_turn: recovery
                .state
                .first_unread_turn
                .or_else(|| Some(turn_id.to_owned())),
            revision: Uuid::new_v4().to_string(),
            last_published_turn: Some(turn_id.to_owned()),
        };
        self.write(thread_id, recovery.expected_checkpoint, state, "attention")
            .await?;
        Ok(true)
    }

    pub async fn update_thread_read_state(
        &self,
        thread_id: ThreadId,
        expected_revision: &str,
        operation: ReadStateOperation,
    ) -> Result<ReadStateUpdate> {
        if !self.thread_exists(thread_id).await? {
            return Ok(ReadStateUpdate::Unavailable);
        }
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover(thread_id).await?;
        if recovery.state.revision != expected_revision {
            return Ok(ReadStateUpdate::Conflict(recovery.state.into_view()));
        }
        let first_unread_turn = match operation {
            ReadStateOperation::Read => None,
            ReadStateOperation::Unread => Some(String::new()),
        };
        let state = ReadStateWire {
            first_unread_turn,
            revision: Uuid::new_v4().to_string(),
            last_published_turn: recovery.state.last_published_turn,
        };
        let updated = state.clone().into_view();
        self.write(
            thread_id,
            recovery.expected_checkpoint,
            state,
            "read_state.write",
        )
        .await?;
        Ok(ReadStateUpdate::Applied(updated))
    }

    pub async fn checkpoint_seq(&self, thread_id: ThreadId) -> Result<Option<i64>> {
        Ok(self
            .store
            .named_projection(&self.namespace(thread_id), PROJECTION_KEY)
            .await?
            .map(|projection| projection.last_authoritative_seq))
    }

    async fn recover(&self, thread_id: ThreadId) -> Result<Recovery> {
        let namespace = self.namespace(thread_id);
        let checkpoint = self
            .store
            .named_projection(&namespace, PROJECTION_KEY)
            .await?;
        let (mut state, after, expected_checkpoint) = match checkpoint {
            Some(projection) => {
                let state: ReadStateWire =
                    serde_json::from_value(Value::Object(projection.payload))?;
                let expected = (
                    projection.last_authoritative_seq,
                    projection.last_materialized_seq,
                );
                (state, projection.last_authoritative_seq, Some(expected))
            }
            None => (ReadStateWire::initial(thread_id), 0, None),
        };
        for event in self
            .store
            .replay_events(&namespace, after, usize::MAX)
            .await?
        {
            state = serde_json::from_value(event.payload)?;
        }
        Ok(Recovery {
            state,
            expected_checkpoint,
        })
    }

    async fn write(
        &self,
        thread_id: ThreadId,
        expected_checkpoint: Option<(i64, i64)>,
        state: ReadStateWire,
        operation: &str,
    ) -> Result<()> {
        let event = self
            .store
            .append_entity_event(
                &self.namespace(thread_id),
                NewEntityEvent {
                    event_id: Uuid::new_v4().to_string(),
                    entity_kind: "codex.thread_read_state".to_owned(),
                    entity_id: thread_id.to_string(),
                    op: operation.to_owned(),
                    payload: serde_json::to_value(&state)?,
                },
            )
            .await?;
        let payload = match serde_json::to_value(state)? {
            Value::Object(payload) => payload,
            _ => return Err(anyhow!("read-state checkpoint must be an object")),
        };
        let (expected_authoritative, expected_materialized) = expected_checkpoint
            .map_or((None, None), |(authoritative, materialized)| {
                (Some(authoritative), Some(materialized))
            });
        let updated = self
            .store
            .compare_and_swap_named_projection(
                &self.namespace(thread_id),
                PROJECTION_KEY,
                expected_authoritative,
                expected_materialized,
                NamedProjectionWrite {
                    payload,
                    last_authoritative_seq: event.event.seq,
                    last_materialized_seq: event.event.seq,
                    projection_schema_version: 1,
                    materialization_status: "materialized".to_owned(),
                },
            )
            .await?;
        if !updated {
            bail!("read-state projection changed concurrently");
        }
        Ok(())
    }

    async fn thread_exists(&self, thread_id: ThreadId) -> Result<bool> {
        let records = read_records(
            self.store.as_ref(),
            &scope(&self.workspace_id),
            NODES_TABLE,
            Some(vec![format!("codex.thread:{thread_id}")]),
        )
        .await?;
        Ok(records.into_iter().any(|record| {
            !is_tombstoned(&record)
                && record.metadata.get("codex_kind").and_then(Value::as_str) == Some("codex.thread")
        }))
    }

    fn namespace(&self, thread_id: ThreadId) -> String {
        format!("codex.read-state:{}:{thread_id}", self.workspace_id)
    }
}

struct Recovery {
    state: ReadStateWire,
    expected_checkpoint: Option<(i64, i64)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ReadStateWire {
    first_unread_turn: Option<String>,
    revision: String,
    last_published_turn: Option<String>,
}

impl ReadStateWire {
    fn initial(thread_id: ThreadId) -> Self {
        Self {
            first_unread_turn: None,
            revision: format!("initial:{thread_id}"),
            last_published_turn: None,
        }
    }

    fn into_view(self) -> ThreadReadState {
        ThreadReadState {
            first_unread_turn: self.first_unread_turn,
            revision: self.revision,
        }
    }
}
