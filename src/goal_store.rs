use std::sync::Arc;

use anyhow::{Result, anyhow, bail};
use chrono::{DateTime, Utc};
use codex_protocol::ThreadId;
use codex_state::{ThreadGoal, ThreadGoalStatus};
use kogwistar_store::{
    EntityEvent, EventWriteStore, NamedProjectionWrite, NewEntityEvent, ProjectionWriteStore,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;
use uuid::Uuid;

const PROJECTION_KEY: &str = "thread_goal";

pub struct KogwistarGoalStore<S> {
    store: Arc<S>,
    workspace_id: String,
    operation_lock: Arc<Mutex<()>>,
}

impl<S> Clone for KogwistarGoalStore<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            workspace_id: self.workspace_id.clone(),
            operation_lock: Arc::clone(&self.operation_lock),
        }
    }
}

impl<S: EventWriteStore + ProjectionWriteStore + 'static> KogwistarGoalStore<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            workspace_id: workspace_id.into(),
            operation_lock: Arc::new(Mutex::new(())),
        }
    }

    pub async fn get_thread_goal(&self, thread_id: ThreadId) -> Result<Option<ThreadGoal>> {
        self.recover(thread_id)
            .await?
            .state
            .goal
            .map(GoalWire::into_goal)
            .transpose()
    }

    pub async fn replace_thread_goal_snapshot(&self, goal: &ThreadGoal) -> Result<()> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover(goal.thread_id).await?;
        let wire = GoalWire::from_goal(goal);
        let state = GoalStateWire {
            goal: Some(wire.clone()),
            deferral: true,
        };
        let event = self
            .append(goal.thread_id, "snapshot", serde_json::to_value(wire)?)
            .await?;
        self.write_checkpoint(
            goal.thread_id,
            recovery.expected_checkpoint,
            state,
            event.seq,
        )
        .await
    }

    pub async fn delete_thread_goal(&self, thread_id: ThreadId) -> Result<Option<ThreadGoal>> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover(thread_id).await?;
        let Some(previous) = recovery.state.goal.clone() else {
            return Ok(None);
        };
        let state = GoalStateWire {
            goal: None,
            deferral: recovery.state.deferral,
        };
        let event = self.append(thread_id, "delete", Value::Null).await?;
        self.write_checkpoint(thread_id, recovery.expected_checkpoint, state, event.seq)
            .await?;
        previous.into_goal().map(Some)
    }

    pub async fn has_thread_goal_continuation_deferral(&self, thread_id: ThreadId) -> Result<bool> {
        Ok(self.recover(thread_id).await?.state.deferral)
    }

    pub async fn clear_thread_goal_continuation_deferral(&self, thread_id: ThreadId) -> Result<()> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover(thread_id).await?;
        if !recovery.state.deferral {
            return Ok(());
        }
        let state = GoalStateWire {
            goal: recovery.state.goal,
            deferral: false,
        };
        let event = self
            .append(thread_id, "deferral.clear", Value::Null)
            .await?;
        self.write_checkpoint(thread_id, recovery.expected_checkpoint, state, event.seq)
            .await
    }

    pub async fn rebuild_thread_goal_projection(&self, thread_id: ThreadId) -> Result<()> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover(thread_id).await?;
        let latest_seq = self
            .store
            .latest_event_seq(&self.namespace(thread_id))
            .await?;
        self.write_checkpoint(
            thread_id,
            recovery.expected_checkpoint,
            recovery.state,
            latest_seq,
        )
        .await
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
                let state: GoalStateWire =
                    serde_json::from_value(Value::Object(projection.payload))?;
                let expected = (
                    projection.last_authoritative_seq,
                    projection.last_materialized_seq,
                );
                (state, projection.last_authoritative_seq, Some(expected))
            }
            None => (GoalStateWire::default(), 0, None),
        };
        for event in self
            .store
            .replay_events(&namespace, after, usize::MAX)
            .await?
        {
            Self::fold(&mut state, event)?;
        }
        Ok(Recovery {
            state,
            expected_checkpoint,
        })
    }

    fn fold(state: &mut GoalStateWire, event: EntityEvent) -> Result<()> {
        match event.op.as_str() {
            "snapshot" => {
                state.goal = Some(serde_json::from_value(event.payload)?);
                state.deferral = true;
            }
            "delete" => state.goal = None,
            "deferral.clear" => state.deferral = false,
            operation => bail!("unknown thread goal event operation {operation}"),
        }
        Ok(())
    }

    async fn append(
        &self,
        thread_id: ThreadId,
        operation: &str,
        payload: Value,
    ) -> Result<EntityEvent> {
        let appended = self
            .store
            .append_entity_event(
                &self.namespace(thread_id),
                NewEntityEvent {
                    event_id: Uuid::new_v4().to_string(),
                    entity_kind: "codex.thread_goal".to_owned(),
                    entity_id: thread_id.to_string(),
                    op: operation.to_owned(),
                    payload,
                },
            )
            .await?;
        Ok(appended.event)
    }

    async fn write_checkpoint(
        &self,
        thread_id: ThreadId,
        expected_checkpoint: Option<(i64, i64)>,
        state: GoalStateWire,
        event_seq: i64,
    ) -> Result<()> {
        let payload = match serde_json::to_value(state)? {
            Value::Object(payload) => payload,
            _ => return Err(anyhow!("thread goal checkpoint must be an object")),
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
                    last_authoritative_seq: event_seq,
                    last_materialized_seq: event_seq,
                    projection_schema_version: 1,
                    materialization_status: "materialized".to_owned(),
                },
            )
            .await?;
        if !updated {
            bail!("thread goal projection changed concurrently");
        }
        Ok(())
    }

    fn namespace(&self, thread_id: ThreadId) -> String {
        format!("codex.goals:{}:{thread_id}", self.workspace_id)
    }
}

struct Recovery {
    state: GoalStateWire,
    expected_checkpoint: Option<(i64, i64)>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct GoalStateWire {
    goal: Option<GoalWire>,
    deferral: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct GoalWire {
    thread_id: String,
    goal_id: String,
    objective: String,
    status: String,
    token_budget: Option<i64>,
    tokens_used: i64,
    time_used_seconds: i64,
    created_at_ms: i64,
    updated_at_ms: i64,
}

impl GoalWire {
    fn from_goal(goal: &ThreadGoal) -> Self {
        Self {
            thread_id: goal.thread_id.to_string(),
            goal_id: goal.goal_id.clone(),
            objective: goal.objective.clone(),
            status: goal.status.as_str().to_owned(),
            token_budget: goal.token_budget,
            tokens_used: goal.tokens_used,
            time_used_seconds: goal.time_used_seconds,
            created_at_ms: goal.created_at.timestamp_millis(),
            updated_at_ms: goal.updated_at.timestamp_millis(),
        }
    }

    fn into_goal(self) -> Result<ThreadGoal> {
        Ok(ThreadGoal {
            thread_id: ThreadId::from_string(&self.thread_id)?,
            goal_id: self.goal_id,
            objective: self.objective,
            status: ThreadGoalStatus::try_from(self.status.as_str())?,
            token_budget: self.token_budget,
            tokens_used: self.tokens_used,
            time_used_seconds: self.time_used_seconds,
            created_at: datetime(self.created_at_ms)?,
            updated_at: datetime(self.updated_at_ms)?,
        })
    }
}

fn datetime(milliseconds: i64) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp_millis(milliseconds)
        .ok_or_else(|| anyhow!("invalid goal timestamp {milliseconds}"))
}
