mod common;

use codex_state::SessionModelIdStore as _;
use codex_thread_store::{DeleteThreadParams, ThreadStore as _};
use codex_utils_model_facing_id::{ModelFacingId, ModelIdKey, ModelIdKind};
use kogwistar_codex::KogwistarSessionModelIdStore;
use kogwistar_codex::KogwistarThreadStore;

use common::{backend, create_thread_params};

struct TestKind;

impl ModelIdKind for TestKind {
    const PREFIX: &'static str = "test";
    type Key = String;
    type Alias = ModelFacingId;

    fn from_parts(_key: Self::Key, _alias: Self::Alias) -> Self {
        TestKind
    }
}

#[tokio::test]
async fn model_ids_assign_lookup_snapshot_and_fork_recover() {
    let store = KogwistarSessionModelIdStore::new(backend(), "workspace-a");
    let session = codex_protocol::SessionId::default();
    let first_key = ModelIdKey::new::<TestKind>(&"alpha".to_owned()).unwrap();
    assert!(
        store
            .lookup(session, first_key.clone())
            .await
            .unwrap()
            .is_none()
    );

    let first = store
        .get_or_assign(session, first_key.clone())
        .await
        .unwrap();
    let repeated = store
        .get_or_assign(session, first_key.clone())
        .await
        .unwrap();
    assert_eq!(first, repeated);
    let second_key = ModelIdKey::new::<TestKind>(&"beta".to_owned()).unwrap();
    let second = store.get_or_assign(session, second_key).await.unwrap();
    assert_ne!(first, second);

    let snapshot = store.snapshot(session).await.unwrap();
    assert_eq!(snapshot.len(), 1);
    assert_eq!(
        snapshot[0].keys,
        vec!["\"alpha\"".to_owned(), "\"beta\"".to_owned()]
    );

    let fork = codex_protocol::SessionId::default();
    store.initialize(fork, snapshot).await.unwrap();
    assert_eq!(store.lookup(fork, first_key).await.unwrap(), Some(first));
}

#[tokio::test]
async fn model_ids_are_workspace_isolated() {
    let backend = backend();
    let first = KogwistarSessionModelIdStore::new(backend.clone(), "workspace-a");
    let second = KogwistarSessionModelIdStore::new(backend, "workspace-b");
    let session = codex_protocol::SessionId::default();
    let key = ModelIdKey::new::<TestKind>(&"private".to_owned()).unwrap();
    first.get_or_assign(session, key.clone()).await.unwrap();
    assert!(second.lookup(session, key).await.unwrap().is_none());
}

#[tokio::test]
async fn deleting_thread_tombstones_session_model_ids() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = common::thread_id(500);
    store
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    let key = ModelIdKey::new::<TestKind>(&"alias".to_owned()).unwrap();
    let model_ids = store.model_ids().unwrap();
    model_ids
        .get_or_assign(thread.into(), key.clone())
        .await
        .unwrap();
    assert!(
        model_ids
            .lookup(thread.into(), key.clone())
            .await
            .unwrap()
            .is_some()
    );

    store
        .delete_thread(DeleteThreadParams { thread_id: thread })
        .await
        .unwrap();
    assert!(
        model_ids
            .lookup(thread.into(), key)
            .await
            .unwrap()
            .is_none()
    );
}
