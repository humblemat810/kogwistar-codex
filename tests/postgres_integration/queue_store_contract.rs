//! PostgreSQL-backed QueueStore integration tests (CODECX-10).

mod postgres_common;

use postgres_common::postgres_backend;
use codex_thread_store::{ThreadId, MAX_QUEUE_ITEMS, QueueStore, ThreadStoreError};
use kogwistar_codex::KogwistarQueueStore;

#[tokio::test(flavor = "multi_thread")]
async fn queue_persistence_across_fresh_store_instance() {
    let store1 = Arc::new(postgres_backend().await);
    let queue = KogwistarQueueStore::new(store1.clone(), "workspace-test");
    let thread_id = ThreadId::from_u128(100);
    
    let _item = queue.enqueue(thread_id.clone(), "persistent-item".to_owned()).await.unwrap();
    drop(store1);
    
    let store2 = Arc::new(postgres_backend().await);
    let restored_queue = KogwistarQueueStore::new(store2, "workspace-test");
    let items = restored_queue.list_page(thread_id, 0, 10).await.unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].payload, "persistent-item");
}
