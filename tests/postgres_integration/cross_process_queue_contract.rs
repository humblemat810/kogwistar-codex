//! PostgreSQL-backed cross-process queue authority tests (CODECX-10 Phase 2).
//!
//! Two PostgresStore instances simulate separate processes sharing queue state
//! through PostgreSQL. Verifies cross-process visibility, consistency, and
//! cross-instance enqueue/dequeue.

#[path = "../postgres_common/mod.rs"]
mod postgres_common;

use codex_protocol::ThreadId;
use codex_thread_store::QueueStore;
use kogwistar_codex::KogwistarQueueStore;
use postgres_common::postgres_backend;
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread")]
async fn cross_process_queue_enqueue_visible_to_second_instance() {
    // Instance A: writer
    let store_a = Arc::new(postgres_backend().await);
    let queue_a = KogwistarQueueStore::new(store_a.clone(), "workspace-cross");
    let thread = ThreadId::from_u128(200);

    let item_a = queue_a
        .enqueue(thread, "item-from-a".to_owned())
        .await
        .unwrap();
    drop(store_a);

    // Instance B: reader (separate PostgresStore = separate process simulation)
    let store_b = Arc::new(postgres_backend().await);
    let queue_b = KogwistarQueueStore::new(store_b.clone(), "workspace-cross");

    let items = queue_b.list_page(thread, 0, 10).await.unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].id, item_a.id);
    assert_eq!(items[0].payload, "item-from-a");
}

#[tokio::test(flavor = "multi_thread")]
async fn cross_process_queue_update_visible_to_second_instance() {
    let store_a = Arc::new(postgres_backend().await);
    let queue_a = KogwistarQueueStore::new(store_a.clone(), "workspace-cross");
    let thread = ThreadId::from_u128(201);

    let item = queue_a
        .enqueue(thread, "original".to_owned())
        .await
        .unwrap();
    drop(store_a);

    let store_b = Arc::new(postgres_backend().await);
    let queue_b = KogwistarQueueStore::new(store_b.clone(), "workspace-cross");

    let updated = queue_b
        .update(thread, item.id.clone(), "updated-from-b".to_owned())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.payload, "updated-from-b");

    // Instance C re-reads to confirm cross-instance visibility
    let store_c = Arc::new(postgres_backend().await);
    let queue_c = KogwistarQueueStore::new(store_c, "workspace-cross");
    let items = queue_c.list_page(thread, 0, 10).await.unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].payload, "updated-from-b");
}

#[tokio::test(flavor = "multi_thread")]
async fn cross_process_queue_delete_visible_to_second_instance() {
    let store_a = Arc::new(postgres_backend().await);
    let queue_a = KogwistarQueueStore::new(store_a.clone(), "workspace-cross");
    let thread = ThreadId::from_u128(202);

    let item = queue_a
        .enqueue(thread, "to-delete".to_owned())
        .await
        .unwrap();
    drop(store_a);

    let store_b = Arc::new(postgres_backend().await);
    let queue_b = KogwistarQueueStore::new(store_b, "workspace-cross");

    assert!(queue_b.delete(thread, item.id.clone()).await.unwrap());

    let store_c = Arc::new(postgres_backend().await);
    let queue_c = KogwistarQueueStore::new(store_c, "workspace-cross");
    let items = queue_c.list_page(thread, 0, 10).await.unwrap();
    assert!(items.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn cross_process_queue_revision_watch_sees_other_instance_changes() {
    let store_a = Arc::new(postgres_backend().await);
    let queue_a = KogwistarQueueStore::new(store_a.clone(), "workspace-cross");
    let thread = ThreadId::from_u128(203);

    let version_before = queue_a.change_version().await.unwrap();
    drop(store_a);

    let store_b = Arc::new(postgres_backend().await);
    let queue_b = KogwistarQueueStore::new(store_b.clone(), "workspace-cross");

    queue_b
        .enqueue(thread, "cross-instance-item".to_owned())
        .await
        .unwrap();
    let version_after = queue_b.change_version().await.unwrap();
    assert!(version_after > version_before);

    // Instance A (fresh store) sees the change via changes_since
    let store_a2 = Arc::new(postgres_backend().await);
    let queue_a2 = KogwistarQueueStore::new(store_a2, "workspace-cross");
    let changes = queue_a2
        .changes_since(version_before, std::slice::from_ref(&thread))
        .await
        .unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].0, thread);
}
