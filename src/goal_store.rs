use std::sync::Arc;

use anyhow::{Result, anyhow, bail};
use chrono::{DateTime, Utc};
use codex_protocol::ThreadId;
use codex_state::{
    GoalAccountingMode, GoalAccountingOutcome, GoalUpdate, ThreadGoal, ThreadGoalStatus,
};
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

    pub async fn replace_thread_goal(
        &self,
        thread_id: ThreadId,
        objective: &str,
        status: ThreadGoalStatus,
        token_budget: Option<i64>,
    ) -> Result<ThreadGoal> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover(thread_id).await?;
        let goal = new_goal(thread_id, objective, status, token_budget);
        self.write_goal(thread_id, recovery, &goal).await?;
        Ok(goal)
    }

    pub async fn insert_thread_goal(
        &self,
        thread_id: ThreadId,
        objective: &str,
        status: ThreadGoalStatus,
        token_budget: Option<i64>,
    ) -> Result<Option<ThreadGoal>> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover(thread_id).await?;
        if recovery
            .state
            .goal
            .as_ref()
            .is_some_and(|current| current.status != ThreadGoalStatus::Complete.as_str())
        {
            return Ok(None);
        }
        let goal = new_goal(thread_id, objective, status, token_budget);
        self.write_goal(thread_id, recovery, &goal).await?;
        Ok(Some(goal))
    }

    pub async fn update_thread_goal(
        &self,
        thread_id: ThreadId,
        update: GoalUpdate,
    ) -> Result<Option<ThreadGoal>> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover(thread_id).await?;
        let Some(wire) = recovery.state.goal.clone() else {
            return Ok(None);
        };
        if update
            .expected_goal_id
            .as_deref()
            .is_some_and(|expected| expected != wire.goal_id)
        {
            return Ok(None);
        }
        let mut goal = wire.into_goal()?;
        if update.objective.is_none() && update.status.is_none() && update.token_budget.is_none() {
            return Ok(Some(goal));
        }
        if let Some(objective) = update.objective {
            goal.objective = objective;
        }
        if let Some(token_budget) = update.token_budget {
            goal.token_budget = token_budget;
        }
        if let Some(status) = update.status {
            goal.status = if goal.status == ThreadGoalStatus::BudgetLimited
                && matches!(status, ThreadGoalStatus::Paused | ThreadGoalStatus::Blocked)
            {
                ThreadGoalStatus::BudgetLimited
            } else {
                status_after_budget_limit(status, goal.tokens_used, goal.token_budget)
            };
        } else if update.token_budget.is_some() {
            goal.status =
                status_after_budget_limit(goal.status, goal.tokens_used, goal.token_budget);
        }
        goal.updated_at = Utc::now();
        self.write_goal(thread_id, recovery, &goal).await?;
        Ok(Some(goal))
    }

    pub async fn pause_active_thread_goal(
        &self,
        thread_id: ThreadId,
    ) -> Result<Option<ThreadGoal>> {
        self.update_active_status(thread_id, ThreadGoalStatus::Paused)
            .await
    }

    pub async fn usage_limit_active_thread_goal(
        &self,
        thread_id: ThreadId,
    ) -> Result<Option<ThreadGoal>> {
        self.update_active_status(thread_id, ThreadGoalStatus::UsageLimited)
            .await
    }

    async fn update_active_status(
        &self,
        thread_id: ThreadId,
        status: ThreadGoalStatus,
    ) -> Result<Option<ThreadGoal>> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover(thread_id).await?;
        let Some(wire) = recovery.state.goal.clone() else {
            return Ok(None);
        };
        let mut goal = wire.into_goal()?;
        let eligible = goal.status == ThreadGoalStatus::Active
            || (status == ThreadGoalStatus::UsageLimited
                && goal.status == ThreadGoalStatus::BudgetLimited);
        if !eligible {
            return Ok(None);
        }
        goal.status = status;
        goal.updated_at = Utc::now();
        self.write_goal(thread_id, recovery, &goal).await?;
        Ok(Some(goal))
    }

    pub async fn account_thread_goal_usage(
        &self,
        thread_id: ThreadId,
        time_delta_seconds: i64,
        token_delta: i64,
        mode: GoalAccountingMode,
        expected_goal_id: Option<&str>,
    ) -> Result<GoalAccountingOutcome> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover(thread_id).await?;
        let Some(wire) = recovery.state.goal.clone() else {
            return Ok(GoalAccountingOutcome::Unchanged(None));
        };
        let mut goal = wire.into_goal()?;
        if expected_goal_id.is_some_and(|expected| expected != goal.goal_id) {
            return Ok(GoalAccountingOutcome::Unchanged(Some(goal)));
        }
        let time_delta_seconds = time_delta_seconds.max(0);
        let token_delta = token_delta.max(0);
        if time_delta_seconds == 0 && token_delta == 0 {
            return Ok(GoalAccountingOutcome::Unchanged(Some(goal)));
        }
        let eligible = match mode {
            GoalAccountingMode::ActiveStatusOnly => goal.status == ThreadGoalStatus::Active,
            GoalAccountingMode::ActiveOnly => {
                matches!(
                    goal.status,
                    ThreadGoalStatus::Active | ThreadGoalStatus::BudgetLimited
                )
            }
            GoalAccountingMode::ActiveOrComplete => matches!(
                goal.status,
                ThreadGoalStatus::Active
                    | ThreadGoalStatus::BudgetLimited
                    | ThreadGoalStatus::Complete
            ),
            GoalAccountingMode::ActiveOrStopped => true,
        };
        if !eligible {
            return Ok(GoalAccountingOutcome::Unchanged(Some(goal)));
        }
        goal.time_used_seconds += time_delta_seconds;
        goal.tokens_used += token_delta;
        let can_budget_limit = match mode {
            GoalAccountingMode::ActiveStatusOnly
            | GoalAccountingMode::ActiveOnly
            | GoalAccountingMode::ActiveOrComplete => goal.status == ThreadGoalStatus::Active,
            GoalAccountingMode::ActiveOrStopped => true,
        };
        if can_budget_limit {
            if mode == GoalAccountingMode::ActiveOrStopped
                && goal
                    .token_budget
                    .is_some_and(|budget| goal.tokens_used >= budget)
            {
                goal.status = ThreadGoalStatus::BudgetLimited;
            } else {
                goal.status =
                    status_after_budget_limit(goal.status, goal.tokens_used, goal.token_budget);
            }
        }
        goal.updated_at = Utc::now();
        self.write_goal(thread_id, recovery, &goal).await?;
        Ok(GoalAccountingOutcome::Updated(goal))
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
            "goal.write" => state.goal = Some(serde_json::from_value(event.payload)?),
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

    async fn write_goal(
        &self,
        thread_id: ThreadId,
        recovery: Recovery,
        goal: &ThreadGoal,
    ) -> Result<()> {
        let wire = GoalWire::from_goal(goal);
        let state = GoalStateWire {
            goal: Some(wire.clone()),
            deferral: recovery.state.deferral,
        };
        let event = self
            .append(thread_id, "goal.write", serde_json::to_value(wire)?)
            .await?;
        self.write_checkpoint(thread_id, recovery.expected_checkpoint, state, event.seq)
            .await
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

fn new_goal(
    thread_id: ThreadId,
    objective: &str,
    status: ThreadGoalStatus,
    token_budget: Option<i64>,
) -> ThreadGoal {
    let now = Utc::now();
    ThreadGoal {
        thread_id,
        goal_id: Uuid::new_v4().to_string(),
        objective: objective.to_owned(),
        status: status_after_budget_limit(status, 0, token_budget),
        token_budget,
        tokens_used: 0,
        time_used_seconds: 0,
        created_at: now,
        updated_at: now,
    }
}

fn status_after_budget_limit(
    status: ThreadGoalStatus,
    tokens_used: i64,
    token_budget: Option<i64>,
) -> ThreadGoalStatus {
    if status == ThreadGoalStatus::Active
        && token_budget.is_some_and(|budget| tokens_used >= budget)
    {
        ThreadGoalStatus::BudgetLimited
    } else {
        status
    }
}
