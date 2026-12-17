mod common;

use chrono::{TimeZone, Utc};
use codex_state::{
    GoalAccountingMode, GoalAccountingOutcome, GoalUpdate, ThreadGoal, ThreadGoalStatus,
};
use kogwistar_codex::KogwistarGoalStore;
use kogwistar_store::{NamedProjectionWrite, ProjectionReadStore, ProjectionWriteStore};

use common::{backend, thread_id};

fn goal(
    thread_id: codex_protocol::ThreadId,
    goal_id: &str,
    objective: &str,
    updated_at: i64,
) -> ThreadGoal {
    ThreadGoal {
        thread_id,
        goal_id: goal_id.to_owned(),
        objective: objective.to_owned(),
        status: ThreadGoalStatus::Active,
        token_budget: Some(5_000),
        tokens_used: 125,
        time_used_seconds: 30,
        created_at: Utc.timestamp_millis_opt(1_000).unwrap(),
        updated_at: Utc.timestamp_millis_opt(updated_at).unwrap(),
    }
}

#[tokio::test]
async fn goal_snapshot_checkpoint_delta_matches_full_replay() {
    let backend = backend();
    let store = KogwistarGoalStore::new(backend.clone(), "workspace-a");
    let thread = thread_id(700);
    let namespace = format!("codex.goals:workspace-a:{thread}");
    store
        .replace_thread_goal_snapshot(&goal(thread, "goal-one", "first", 2_000))
        .await
        .unwrap();
    assert_eq!(store.checkpoint_seq(thread).await.unwrap(), Some(1));
    let checkpoint = backend
        .named_projection(&namespace, "thread_goal")
        .await
        .unwrap()
        .unwrap();
    backend
        .replace_named_projection(
            &namespace,
            "thread_goal",
            NamedProjectionWrite {
                payload: checkpoint.payload,
                last_authoritative_seq: 0,
                last_materialized_seq: 0,
                projection_schema_version: 1,
                materialization_status: "materialized".to_owned(),
            },
        )
        .await
        .unwrap();

    store
        .replace_thread_goal_snapshot(&goal(thread, "goal-two", "second", 3_000))
        .await
        .unwrap();
    let recovered = store.get_thread_goal(thread).await.unwrap().unwrap();
    assert_eq!(recovered.goal_id, "goal-two");
    assert_eq!(recovered.objective, "second");
    backend
        .clear_named_projection(&namespace, "thread_goal")
        .await
        .unwrap();
    let replayed = store.get_thread_goal(thread).await.unwrap().unwrap();
    assert_eq!(replayed, recovered);
    store.rebuild_thread_goal_projection(thread).await.unwrap();
    assert_eq!(store.checkpoint_seq(thread).await.unwrap(), Some(2));
    assert!(
        store
            .has_thread_goal_continuation_deferral(thread)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn goal_delete_deferral_and_workspace_isolation_survive_replay() {
    let backend = backend();
    let store_a = KogwistarGoalStore::new(backend.clone(), "workspace-a");
    let store_b = KogwistarGoalStore::new(backend, "workspace-b");
    let thread = thread_id(701);
    let goal_a = goal(thread, "goal-a", "workspace A", 2_000);
    store_a.replace_thread_goal_snapshot(&goal_a).await.unwrap();
    store_b
        .replace_thread_goal_snapshot(&goal(thread, "goal-b", "workspace B", 2_000))
        .await
        .unwrap();
    assert_eq!(
        store_a
            .get_thread_goal(thread)
            .await
            .unwrap()
            .unwrap()
            .objective,
        "workspace A"
    );
    assert_eq!(
        store_b
            .get_thread_goal(thread)
            .await
            .unwrap()
            .unwrap()
            .objective,
        "workspace B"
    );

    assert_eq!(
        store_a.delete_thread_goal(thread).await.unwrap(),
        Some(goal_a)
    );
    assert!(store_a.get_thread_goal(thread).await.unwrap().is_none());
    assert!(store_b.get_thread_goal(thread).await.unwrap().is_some());
    assert!(
        store_a
            .has_thread_goal_continuation_deferral(thread)
            .await
            .unwrap()
    );
    store_a
        .clear_thread_goal_continuation_deferral(thread)
        .await
        .unwrap();
    assert!(
        !store_a
            .has_thread_goal_continuation_deferral(thread)
            .await
            .unwrap()
    );
    assert!(store_a.delete_thread_goal(thread).await.unwrap().is_none());
    store_a
        .replace_thread_goal_snapshot(&goal(thread, "goal-a2", "replacement", 3_000))
        .await
        .unwrap();
    assert!(
        store_a
            .has_thread_goal_continuation_deferral(thread)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn goal_insert_update_and_expected_id_conflicts_match_codex() {
    let store = KogwistarGoalStore::new(backend(), "workspace-a");
    let thread = thread_id(702);
    let inserted = store
        .insert_thread_goal(thread, "initial", ThreadGoalStatus::Active, Some(0))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inserted.status, ThreadGoalStatus::BudgetLimited);
    assert!(
        store
            .insert_thread_goal(thread, "duplicate", ThreadGoalStatus::Active, Some(100))
            .await
            .unwrap()
            .is_none()
    );

    let replaced = store
        .replace_thread_goal(thread, "replacement", ThreadGoalStatus::Active, Some(100))
        .await
        .unwrap();
    assert_eq!(replaced.tokens_used, 0);
    assert_eq!(replaced.time_used_seconds, 0);
    assert_eq!(store.checkpoint_seq(thread).await.unwrap(), Some(2));
    assert!(
        store
            .update_thread_goal(
                thread,
                GoalUpdate {
                    objective: Some("wrong".to_owned()),
                    status: None,
                    token_budget: None,
                    expected_goal_id: Some("not-current".to_owned()),
                },
            )
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(store.checkpoint_seq(thread).await.unwrap(), Some(2));

    let updated = store
        .update_thread_goal(
            thread,
            GoalUpdate {
                objective: Some("updated".to_owned()),
                status: Some(ThreadGoalStatus::Paused),
                token_budget: Some(Some(200)),
                expected_goal_id: Some(replaced.goal_id.clone()),
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.objective, "updated");
    assert_eq!(updated.status, ThreadGoalStatus::Paused);
    assert_eq!(
        updated.created_at.timestamp_millis(),
        replaced.created_at.timestamp_millis()
    );
    assert!(
        store
            .pause_active_thread_goal(thread)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .usage_limit_active_thread_goal(thread)
            .await
            .unwrap()
            .is_none()
    );

    let budget_limited = store
        .update_thread_goal(
            thread,
            GoalUpdate {
                objective: None,
                status: Some(ThreadGoalStatus::Active),
                token_budget: Some(Some(0)),
                expected_goal_id: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(budget_limited.status, ThreadGoalStatus::BudgetLimited);
    assert!(
        store
            .pause_active_thread_goal(thread)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .usage_limit_active_thread_goal(thread)
            .await
            .unwrap()
            .unwrap()
            .status,
        ThreadGoalStatus::UsageLimited
    );
    store
        .update_thread_goal(
            thread,
            GoalUpdate {
                objective: None,
                status: Some(ThreadGoalStatus::Complete),
                token_budget: None,
                expected_goal_id: None,
            },
        )
        .await
        .unwrap();
    assert!(
        store
            .insert_thread_goal(thread, "next goal", ThreadGoalStatus::Active, None)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn goal_accounting_modes_apply_usage_and_budget_limits() {
    let store = KogwistarGoalStore::new(backend(), "workspace-a");
    let thread = thread_id(703);
    let goal = store
        .replace_thread_goal(thread, "accounting", ThreadGoalStatus::Active, Some(100))
        .await
        .unwrap();
    assert!(matches!(
        store
            .account_thread_goal_usage(
                thread,
                10,
                10,
                GoalAccountingMode::ActiveOnly,
                Some("not-current"),
            )
            .await
            .unwrap(),
        GoalAccountingOutcome::Unchanged(Some(current)) if current.goal_id == goal.goal_id
    ));
    assert!(matches!(
        store
            .account_thread_goal_usage(thread, -1, -1, GoalAccountingMode::ActiveOnly, None)
            .await
            .unwrap(),
        GoalAccountingOutcome::Unchanged(Some(current)) if current.tokens_used == 0
    ));

    let first = store
        .account_thread_goal_usage(thread, 20, 40, GoalAccountingMode::ActiveStatusOnly, None)
        .await
        .unwrap();
    assert!(matches!(
        first,
        GoalAccountingOutcome::Updated(ref current)
            if current.tokens_used == 40 && current.time_used_seconds == 20
    ));
    let limited = store
        .account_thread_goal_usage(thread, 0, 60, GoalAccountingMode::ActiveStatusOnly, None)
        .await
        .unwrap();
    assert!(matches!(
        limited,
        GoalAccountingOutcome::Updated(ref current)
            if current.status == ThreadGoalStatus::BudgetLimited && current.tokens_used == 100
    ));
    assert!(matches!(
        store
            .account_thread_goal_usage(thread, 0, 50, GoalAccountingMode::ActiveStatusOnly, None)
            .await
            .unwrap(),
        GoalAccountingOutcome::Unchanged(Some(current)) if current.tokens_used == 100
    ));
    let in_flight = store
        .account_thread_goal_usage(thread, 0, 50, GoalAccountingMode::ActiveOnly, None)
        .await
        .unwrap();
    assert!(matches!(
        in_flight,
        GoalAccountingOutcome::Updated(ref current) if current.tokens_used == 150
    ));

    store
        .update_thread_goal(
            thread,
            GoalUpdate {
                objective: None,
                status: Some(ThreadGoalStatus::Active),
                token_budget: Some(Some(200)),
                expected_goal_id: None,
            },
        )
        .await
        .unwrap();
    store
        .update_thread_goal(
            thread,
            GoalUpdate {
                objective: None,
                status: Some(ThreadGoalStatus::Complete),
                token_budget: None,
                expected_goal_id: None,
            },
        )
        .await
        .unwrap();
    let completed = store
        .account_thread_goal_usage(thread, 0, 10, GoalAccountingMode::ActiveOrComplete, None)
        .await
        .unwrap();
    assert!(matches!(
        completed,
        GoalAccountingOutcome::Updated(ref current)
            if current.status == ThreadGoalStatus::Complete && current.tokens_used == 160
    ));
    store
        .update_thread_goal(
            thread,
            GoalUpdate {
                objective: None,
                status: Some(ThreadGoalStatus::Paused),
                token_budget: Some(Some(150)),
                expected_goal_id: None,
            },
        )
        .await
        .unwrap();
    let stopped = store
        .account_thread_goal_usage(thread, 1, 1, GoalAccountingMode::ActiveOrStopped, None)
        .await
        .unwrap();
    assert!(matches!(
        stopped,
        GoalAccountingOutcome::Updated(ref current)
            if current.status == ThreadGoalStatus::BudgetLimited && current.tokens_used == 161
    ));
}
