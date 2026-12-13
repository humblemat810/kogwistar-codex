mod common;

use codex_thread_store::{MAX_QUEUE_ITEMS, QueueStore, ThreadStoreError};
use kogwistar_codex::KogwistarQueueStore;

use common::{backend, thread_id};

#[tokio::test]
async fn queue_supports_mutation_pagination_reorder_and_revision_watch() {
    let store = KogwistarQueueStore::new(backend(), "workspace-a");
    let thread = thread_id(40);
    let first = store.enqueue(thread, "first".to_owned()).await.unwrap();
    let second = store.enqueue(thread, "second".to_owned()).await.unwrap();
    let initial_version = store.change_version().await.unwrap();
    assert_eq!(initial_version, 2);
    assert_eq!(
        store.changes_since(0, &[thread]).await.unwrap(),
        vec![(thread, initial_version)]
    );

    let updated = store
        .update(thread, first.id.clone(), "first-updated".to_owned())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.payload, "first-updated");
    let updated_version = store.change_version().await.unwrap();
    assert!(updated_version > initial_version);
    assert_eq!(
        store
            .changes_since(initial_version, &[thread])
            .await
            .unwrap(),
        vec![(thread, updated_version)]
    );

    let page = store.list_page(thread, 1, 1).await.unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].id, second.id);

    store
        .reorder(thread, vec![second.id.clone(), first.id.clone()])
        .await
        .unwrap();
    let reordered = store.list_page(thread, 0, 10).await.unwrap();
    assert_eq!(reordered[0].id, second.id);
    assert_eq!(reordered[1].id, first.id);

    let error = store
        .reorder(thread, vec![first.id.clone(), first.id.clone()])
        .await
        .unwrap_err();
    assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
    assert!(!store.delete(thread_id(41), first.id.clone()).await.unwrap());
    assert!(store.delete(thread, first.id.clone()).await.unwrap());
    assert!(
        store
            .update(thread, first.id, "missing".to_owned())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(store.list_page(thread, 0, 10).await.unwrap().len(), 1);
}

#[tokio::test]
async fn queue_enforces_codex_capacity() {
    let store = KogwistarQueueStore::new(backend(), "workspace-a");
    let thread = thread_id(50);
    for index in 0..MAX_QUEUE_ITEMS {
        store.enqueue(thread, index.to_string()).await.unwrap();
    }
    let error = store
        .enqueue(thread, "overflow".to_owned())
        .await
        .unwrap_err();
    assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
    assert_eq!(
        store
            .list_page(thread, 0, MAX_QUEUE_ITEMS + 1)
            .await
            .unwrap()
            .len(),
        MAX_QUEUE_ITEMS
    );
}

#[tokio::test]
async fn cloned_stores_serialize_concurrent_enqueue() {
    let store = KogwistarQueueStore::new(backend(), "workspace-a");
    let thread = thread_id(60);
    let mut tasks = Vec::new();
    for index in 0..20 {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            store.enqueue(thread, index.to_string()).await.unwrap()
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let items = store.list_page(thread, 0, 30).await.unwrap();
    assert_eq!(items.len(), 20);
    assert_eq!(store.change_version().await.unwrap(), 20);
    let mut ids = items.into_iter().map(|item| item.id).collect::<Vec<_>>();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 20);
}

#[tokio::test]
async fn queues_are_workspace_isolated() {
    let backend = backend();
    let first = KogwistarQueueStore::new(backend.clone(), "workspace-a");
    let second = KogwistarQueueStore::new(backend, "workspace-b");
    let thread = thread_id(70);
    first.enqueue(thread, "private".to_owned()).await.unwrap();
    assert_eq!(first.list_page(thread, 0, 10).await.unwrap().len(), 1);
    assert!(second.list_page(thread, 0, 10).await.unwrap().is_empty());
}
