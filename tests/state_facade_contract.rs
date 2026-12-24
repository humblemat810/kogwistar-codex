mod common;

use std::collections::BTreeMap;

use codex_state::{LogEntry, ProjectRoot, ThreadGoalStatus};
use codex_thread_store::ThreadStore;
use kogwistar_codex::KogwistarStateFacade;

fn log_entry(thread_id: &str, message: &str) -> LogEntry {
    LogEntry {
        ts: 1,
        ts_nanos: 0,
        level: "INFO".to_owned(),
        target: "test".to_owned(),
        message: Some(message.to_owned()),
        feedback_log_body: Some(message.to_owned()),
        thread_id: Some(thread_id.to_owned()),
        process_uuid: Some("process-one".to_owned()),
        module_path: Some("mod".to_owned()),
        file: Some("main.rs".to_owned()),
        line: Some(7),
    }
}

#[tokio::test]
async fn state_facade_serves_all_state_surfaces_across_restart() {
    let backend = common::backend();
    let thread = common::thread_id(901);
    {
        let facade = KogwistarStateFacade::new(backend.clone(), "workspace-a");
        facade
            .threads()
            .create_thread(common::create_thread_params(thread))
            .await
            .unwrap();
        let goal = facade
            .thread_goals()
            .insert_thread_goal(
                thread,
                "ship the facade",
                ThreadGoalStatus::Active,
                Some(1_000),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(goal.objective, "ship the facade");
        assert!(
            facade
                .read_state()
                .publish_thread_attention(thread, "turn-1")
                .await
                .unwrap()
        );
        let created = facade
            .projects()
            .create_project(
                "Work".to_owned(),
                vec![ProjectRoot {
                    path: "/tmp/facade".to_owned(),
                }],
                BTreeMap::new(),
                &[thread.to_string()],
                "state:facade",
            )
            .await
            .unwrap();
        assert!(created.created);
        facade
            .logs()
            .insert_log(&log_entry(&thread.to_string(), "facade log"))
            .await
            .unwrap();
    }

    // Simulate a process restart: a fresh facade over the same canonical store
    // must recover every surface from the event stream alone.
    let facade = KogwistarStateFacade::new(backend, "workspace-a");
    let goal = facade
        .thread_goals()
        .get_thread_goal(thread)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(goal.objective, "ship the facade");
    let states = facade
        .read_state()
        .thread_read_states(&[thread])
        .await
        .unwrap();
    assert!(states.contains_key(&thread));
    let project = facade
        .projects()
        .get_project_by_idempotency_key("state:facade")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(project.name, "Work");
    let feedback = facade
        .logs()
        .query_feedback_logs_for_threads(&[&thread.to_string()])
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&feedback).contains("facade log"));
}
