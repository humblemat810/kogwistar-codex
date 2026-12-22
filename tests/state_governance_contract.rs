mod common;

use codex_state::{
    GuardianReviewRecord, MAX_GUARDIAN_REVIEW_BYTES, MAX_GUARDIAN_REVIEW_RECORDS,
    MAX_GUARDIAN_REVIEW_RECORDS_PER_THREAD, RemoteControlEnrollmentRecord,
};
use kogwistar_codex::{KogwistarGuardianFeedback, KogwistarRemoteControl};

fn review(id: &str, thread: codex_protocol::ThreadId, message: &str) -> GuardianReviewRecord {
    GuardianReviewRecord {
        id: id.to_owned(),
        thread_id: thread,
        record: message.as_bytes().to_vec(),
    }
}

#[tokio::test]
async fn guardian_feedback_retention_caps_match_codex_budgets() {
    let backend = common::backend();
    let store = KogwistarGuardianFeedback::new(backend.clone(), "workspace-a");
    let thread_a = common::thread_id(940);
    let thread_b = common::thread_id(941);

    // The size guard rejects records that are not strictly below the budget.
    let oversized = GuardianReviewRecord {
        id: "oversized".to_owned(),
        thread_id: thread_a,
        record: vec![0; MAX_GUARDIAN_REVIEW_BYTES],
    };
    assert!(
        store
            .record_guardian_review_failure(&oversized)
            .await
            .is_err()
    );
    assert!(
        store
            .list_guardian_review_records()
            .await
            .unwrap()
            .is_empty()
    );

    // Per-thread cap: ten records for one thread retain the newest eight.
    for index in 1..=10 {
        store
            .record_guardian_review_failure(&review(
                &format!("a{index:02}"),
                thread_a,
                "thread-a review",
            ))
            .await
            .unwrap();
    }
    let listed = store.list_guardian_review_records().await.unwrap();
    assert_eq!(listed.len(), MAX_GUARDIAN_REVIEW_RECORDS_PER_THREAD);
    assert!(listed.iter().all(|record| record.id.starts_with('a')));
    assert!(listed.windows(2).all(|pair| pair[0].id < pair[1].id));
    assert_eq!(listed.first().unwrap().id, "a03");
    assert_eq!(listed.last().unwrap().id, "a10");

    // Global record budget: eight full threads push the total past the cap and
    // evict the oldest records first.
    for thread_index in 0..8_u32 {
        let thread = common::thread_id(950 + u128::from(thread_index));
        for index in 1..=8 {
            store
                .record_guardian_review_failure(&review(
                    &format!("{}{index:02}", (b'b' + thread_index as u8) as char),
                    thread,
                    "global budget review",
                ))
                .await
                .unwrap();
        }
    }
    let listed = store.list_guardian_review_records().await.unwrap();
    assert_eq!(listed.len(), MAX_GUARDIAN_REVIEW_RECORDS);
    assert!(listed.iter().all(|record| !record.id.starts_with('a')));

    // Cumulative byte budget: the older record is evicted once the newest
    // record exhausts the budget.
    let byte_store = KogwistarGuardianFeedback::new(common::backend(), "byte-budget");
    let first = GuardianReviewRecord {
        id: "byte-1".to_owned(),
        thread_id: thread_b,
        record: vec![1; MAX_GUARDIAN_REVIEW_BYTES - 1],
    };
    let second = GuardianReviewRecord {
        id: "byte-2".to_owned(),
        thread_id: thread_b,
        record: vec![2; MAX_GUARDIAN_REVIEW_BYTES - 1],
    };
    byte_store
        .record_guardian_review_failure(&first)
        .await
        .unwrap();
    byte_store
        .record_guardian_review_failure(&second)
        .await
        .unwrap();
    let listed = byte_store.list_guardian_review_records().await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, "byte-2");

    // Recovery from the canonical event log matches the in-memory view.
    let recovered = KogwistarGuardianFeedback::new(backend, "workspace-a");
    assert_eq!(
        recovered
            .list_guardian_review_records()
            .await
            .unwrap()
            .len(),
        MAX_GUARDIAN_REVIEW_RECORDS
    );
}

#[tokio::test]
async fn remote_control_enrollment_upsert_preserves_enabled_and_toggles() {
    let backend = common::backend();
    let store = KogwistarRemoteControl::new(backend.clone(), "workspace-a");
    let record = RemoteControlEnrollmentRecord {
        websocket_url: "wss://control.example".to_owned(),
        account_id: "account-a".to_owned(),
        app_server_client_name: Some("vscode".to_owned()),
        server_id: "server-1".to_owned(),
        environment_id: "env-1".to_owned(),
        server_name: "box-1".to_owned(),
        remote_control_enabled: Some(true),
    };
    assert!(
        store
            .get_remote_control_enrollment("wss://control.example", "account-a", Some("vscode"))
            .await
            .unwrap()
            .is_none()
    );
    store
        .upsert_remote_control_enrollment(&record)
        .await
        .unwrap();
    assert_eq!(
        store
            .get_remote_control_enrollment("wss://control.example", "account-a", Some("vscode"))
            .await
            .unwrap()
            .unwrap(),
        record
    );

    // A conflicting upsert updates the server identity and preserves the
    // stored enabled flag, exactly like the upstream ON CONFLICT clause.
    let mut updated = record.clone();
    updated.server_name = "box-2".to_owned();
    updated.environment_id = "env-2".to_owned();
    updated.remote_control_enabled = Some(false);
    store
        .upsert_remote_control_enrollment(&updated)
        .await
        .unwrap();
    let fetched = store
        .get_remote_control_enrollment("wss://control.example", "account-a", Some("vscode"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fetched.server_name, "box-2");
    assert_eq!(fetched.environment_id, "env-2");
    assert_eq!(fetched.remote_control_enabled, Some(true));

    // A missing client name is stored under the empty key and is distinct
    // from any named client.
    let mut none_record = record.clone();
    none_record.app_server_client_name = None;
    store
        .upsert_remote_control_enrollment(&none_record)
        .await
        .unwrap();
    assert!(
        store
            .get_remote_control_enrollment("wss://control.example", "account-a", None)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .get_remote_control_enrollment("wss://control.example", "account-a", Some("other"))
            .await
            .unwrap()
            .is_none()
    );

    assert_eq!(
        store
            .set_remote_control_enabled("wss://control.example", "account-a", Some("vscode"), false)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .get_remote_control_enrollment("wss://control.example", "account-a", Some("vscode"))
            .await
            .unwrap()
            .unwrap()
            .remote_control_enabled,
        Some(false)
    );
    assert_eq!(
        store
            .set_remote_control_enabled("wss://control.example", "missing", None, true)
            .await
            .unwrap(),
        0
    );

    assert_eq!(
        store
            .delete_remote_control_enrollment("wss://control.example", "account-a", Some("vscode"))
            .await
            .unwrap(),
        1
    );
    assert!(
        store
            .get_remote_control_enrollment("wss://control.example", "account-a", Some("vscode"))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .delete_remote_control_enrollment("wss://control.example", "account-a", Some("vscode"))
            .await
            .unwrap(),
        0
    );

    // The unnamed enrollment survives, recovers from the event log, and stays
    // isolated from another workspace.
    let recovered = KogwistarRemoteControl::new(backend.clone(), "workspace-a");
    assert!(
        recovered
            .get_remote_control_enrollment("wss://control.example", "account-a", None)
            .await
            .unwrap()
            .is_some()
    );
    let isolated = KogwistarRemoteControl::new(backend, "workspace-b");
    assert!(
        isolated
            .get_remote_control_enrollment("wss://control.example", "account-a", None)
            .await
            .unwrap()
            .is_none()
    );
}
