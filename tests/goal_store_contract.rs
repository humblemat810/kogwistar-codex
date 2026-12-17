mod common;

use chrono::{TimeZone, Utc};
use codex_state::{ThreadGoal, ThreadGoalStatus};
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
