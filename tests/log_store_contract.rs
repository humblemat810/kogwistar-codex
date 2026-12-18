mod common;

use codex_state::{LogEntry, LogQuery};
use kogwistar_codex::KogwistarLogStore;
use kogwistar_store::{NamedProjectionWrite, ProjectionReadStore, ProjectionWriteStore};

fn entry(
    ts: i64,
    level: &str,
    thread_id: Option<&str>,
    process_uuid: Option<&str>,
    message: &str,
) -> LogEntry {
    LogEntry {
        ts,
        ts_nanos: 0,
        level: level.to_owned(),
        target: "test".to_owned(),
        message: Some(message.to_owned()),
        feedback_log_body: Some(message.to_owned()),
        thread_id: thread_id.map(str::to_owned),
        process_uuid: process_uuid.map(str::to_owned),
        module_path: Some("mod".to_owned()),
        file: Some("main.rs".to_owned()),
        line: Some(7),
    }
}

#[tokio::test]
async fn log_insert_query_filters_feedback_and_max_id() {
    let store = KogwistarLogStore::new(common::backend(), "workspace-a");
    store
        .insert_logs(&[
            entry(1, "INFO", Some("thread-one"), Some("process-one"), "alpha"),
            entry(2, "WARN", None, Some("process-one"), "threadless"),
            entry(3, "DEBUG", Some("thread-two"), Some("process-two"), "other"),
        ])
        .await
        .unwrap();
    let filtered = store
        .query_logs(&LogQuery {
            levels_upper: vec!["INFO".to_owned(), "WARN".to_owned()],
            thread_ids: vec!["thread-one".to_owned()],
            include_threadless: true,
            module_like: vec!["od".to_owned()],
            file_like: vec!["main".to_owned()],
            search: Some("a".to_owned()),
            ..LogQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(filtered.len(), 2);
    assert_eq!(filtered[0].message.as_deref(), Some("alpha"));
    assert_eq!(filtered[1].message.as_deref(), Some("threadless"));
    assert_eq!(
        store
            .max_log_id(&LogQuery {
                search: Some("alpha".to_owned()),
                ..LogQuery::default()
            })
            .await
            .unwrap(),
        1
    );
    let descending = store
        .query_logs(&LogQuery {
            after_id: Some(1),
            limit: Some(1),
            descending: true,
            ..LogQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(descending[0].id, 3);

    let feedback =
        String::from_utf8(store.query_feedback_logs("thread-one").await.unwrap()).unwrap();
    assert!(feedback.contains("alpha"));
    assert!(feedback.contains("threadless"));
    assert!(!feedback.contains("other"));
    assert!(feedback.find("alpha").unwrap() < feedback.find("threadless").unwrap());
    let isolated = KogwistarLogStore::new(common::backend(), "workspace-b");
    assert!(
        isolated
            .query_logs(&LogQuery::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn log_partition_retention_and_stale_checkpoint_replay() {
    let backend = common::backend();
    let store = KogwistarLogStore::new(backend.clone(), "workspace-a");
    let entries = (0..=1_000)
        .map(|index| entry(index, "INFO", Some("thread-one"), Some("process-one"), "x"))
        .collect::<Vec<_>>();
    store.insert_logs(&entries).await.unwrap();
    let retained = store.query_logs(&LogQuery::default()).await.unwrap();
    assert_eq!(retained.len(), 1_000);
    assert_eq!(retained.first().unwrap().id, 2);
    assert_eq!(retained.last().unwrap().id, 1_001);

    let namespace = "codex.logs:workspace-a";
    let checkpoint = backend
        .named_projection(namespace, "log_state")
        .await
        .unwrap()
        .unwrap();
    backend
        .replace_named_projection(
            namespace,
            "log_state",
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
    let recovered = store.query_logs(&LogQuery::default()).await.unwrap();
    backend
        .clear_named_projection(namespace, "log_state")
        .await
        .unwrap();
    let replayed = store.query_logs(&LogQuery::default()).await.unwrap();
    assert_eq!(replayed.len(), recovered.len());
    assert_eq!(replayed.first().unwrap().id, recovered.first().unwrap().id);
    store.rebuild_log_projection().await.unwrap();
    assert_eq!(store.checkpoint_seq().await.unwrap(), Some(1_002));
}

#[tokio::test]
async fn log_maintenance_pruning_is_idempotent_across_partitions() {
    let store = KogwistarLogStore::new(common::backend(), "workspace-a");
    let threaded = (0..=1_000)
        .map(|index| entry(index, "INFO", Some("thread-one"), Some("process-one"), "x"))
        .collect::<Vec<_>>();
    let threadless = (0..=1_000)
        .map(|index| entry(index, "INFO", None, Some("process-one"), "x"))
        .collect::<Vec<_>>();
    store.insert_logs(&threaded).await.unwrap();
    store.insert_logs(&threadless).await.unwrap();
    let before = store.checkpoint_seq().await.unwrap();
    assert_eq!(store.prune_logs().await.unwrap(), 0);
    assert_eq!(store.prune_logs().await.unwrap(), 0);
    assert_eq!(store.checkpoint_seq().await.unwrap(), before);
    assert_eq!(
        store
            .query_logs(&LogQuery {
                thread_ids: vec!["thread-one".to_owned()],
                ..LogQuery::default()
            })
            .await
            .unwrap()
            .len(),
        1_000
    );
    assert_eq!(
        store
            .query_logs(&LogQuery {
                include_threadless: true,
                ..LogQuery::default()
            })
            .await
            .unwrap()
            .len(),
        1_000
    );
}
