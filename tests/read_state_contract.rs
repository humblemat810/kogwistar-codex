mod common;

use codex_state::{ReadStateOperation, ReadStateUpdate};
use codex_thread_store::ThreadStore;
use kogwistar_codex::{KogwistarReadStateStore, KogwistarThreadStore};
use kogwistar_store::{NamedProjectionWrite, ProjectionReadStore, ProjectionWriteStore};

use common::{backend, create_thread_params, thread_id};

#[tokio::test]
async fn read_state_conflicts_and_attention_dedupe_match_codex() {
    let backend = backend();
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let store = KogwistarReadStateStore::new(backend, "workspace-a");
    let thread = thread_id(710);
    threads
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    let states = store
        .thread_read_states(&[thread, thread_id(711)])
        .await
        .unwrap();
    assert_eq!(states.len(), 1);
    let initial = states.get(&thread).unwrap();
    assert_eq!(initial.first_unread_turn, None);
    assert_eq!(initial.revision, format!("initial:{thread}"));

    let read = store
        .update_thread_read_state(thread, &initial.revision, ReadStateOperation::Read)
        .await
        .unwrap();
    let ReadStateUpdate::Applied(read) = read else {
        panic!("expected applied read");
    };
    assert!(matches!(
        store
            .update_thread_read_state(thread, &initial.revision, ReadStateOperation::Unread)
            .await
            .unwrap(),
        ReadStateUpdate::Conflict(current) if current.revision == read.revision
    ));
    let unread = store
        .update_thread_read_state(thread, &read.revision, ReadStateOperation::Unread)
        .await
        .unwrap();
    let ReadStateUpdate::Applied(unread) = unread else {
        panic!("expected applied unread");
    };
    assert_eq!(unread.first_unread_turn.as_deref(), Some(""));

    assert!(
        store
            .publish_thread_attention(thread, "turn-one")
            .await
            .unwrap()
    );
    assert!(
        !store
            .publish_thread_attention(thread, "turn-one")
            .await
            .unwrap()
    );
    let attended = store
        .thread_read_states(&[thread])
        .await
        .unwrap()
        .remove(&thread)
        .unwrap();
    assert_eq!(attended.first_unread_turn.as_deref(), Some(""));
    assert_ne!(attended.revision, unread.revision);

    let read_again = store
        .update_thread_read_state(thread, &attended.revision, ReadStateOperation::Read)
        .await
        .unwrap();
    let ReadStateUpdate::Applied(read_again) = read_again else {
        panic!("expected second applied read");
    };
    assert!(
        store
            .publish_thread_attention(thread, "turn-two")
            .await
            .unwrap()
    );
    let latest = store
        .thread_read_states(&[thread])
        .await
        .unwrap()
        .remove(&thread)
        .unwrap();
    assert_eq!(latest.first_unread_turn.as_deref(), Some("turn-two"));
    assert_ne!(latest.revision, read_again.revision);
}

#[tokio::test]
async fn read_state_checkpoint_delta_recovers_without_materializing_missing_threads() {
    let backend = backend();
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let store = KogwistarReadStateStore::new(backend.clone(), "workspace-a");
    let thread = thread_id(712);
    threads
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    let namespace = format!("codex.read-state:workspace-a:{thread}");
    assert!(
        store
            .publish_thread_attention(thread, "turn-one")
            .await
            .unwrap()
    );
    let checkpoint = backend
        .named_projection(&namespace, "read_state")
        .await
        .unwrap()
        .unwrap();
    backend
        .replace_named_projection(
            &namespace,
            "read_state",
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
    assert!(
        store
            .publish_thread_attention(thread, "turn-two")
            .await
            .unwrap()
    );
    let recovered = store
        .thread_read_states(&[thread])
        .await
        .unwrap()
        .remove(&thread)
        .unwrap();
    assert_eq!(recovered.first_unread_turn.as_deref(), Some("turn-one"));
    assert_eq!(store.checkpoint_seq(thread).await.unwrap(), Some(2));

    backend
        .clear_named_projection(&namespace, "read_state")
        .await
        .unwrap();
    let replayed = store
        .thread_read_states(&[thread])
        .await
        .unwrap()
        .remove(&thread)
        .unwrap();
    assert_eq!(replayed, recovered);
    let missing = thread_id(713);
    assert!(
        !store
            .publish_thread_attention(missing, "turn-x")
            .await
            .unwrap()
    );
    assert!(matches!(
        store
            .update_thread_read_state(missing, "initial:any", ReadStateOperation::Unread)
            .await
            .unwrap(),
        ReadStateUpdate::Unavailable
    ));
}
