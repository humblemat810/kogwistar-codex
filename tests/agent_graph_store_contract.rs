mod common;

use codex_agent_graph_store::{AgentGraphStore, ThreadSpawnEdgeStatus};
use kogwistar_codex::KogwistarAgentGraphStore;

use common::{backend, thread_id};

#[tokio::test]
async fn upsert_reparents_one_child_and_filters_status() {
    let store = KogwistarAgentGraphStore::new(backend(), "workspace-a");
    let first_parent = thread_id(10);
    let second_parent = thread_id(11);
    let child = thread_id(12);

    store
        .upsert_thread_spawn_edge(first_parent, child, ThreadSpawnEdgeStatus::Open)
        .await
        .unwrap();
    store
        .upsert_thread_spawn_edge(second_parent, child, ThreadSpawnEdgeStatus::Closed)
        .await
        .unwrap();

    assert!(
        store
            .list_thread_spawn_children(first_parent, None)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .list_thread_spawn_children(second_parent, Some(ThreadSpawnEdgeStatus::Closed))
            .await
            .unwrap(),
        vec![child]
    );

    store
        .set_thread_spawn_edge_status(child, ThreadSpawnEdgeStatus::Open)
        .await
        .unwrap();
    store
        .set_thread_spawn_edge_status(thread_id(999), ThreadSpawnEdgeStatus::Closed)
        .await
        .unwrap();
    assert_eq!(
        store
            .list_thread_spawn_children(second_parent, Some(ThreadSpawnEdgeStatus::Open))
            .await
            .unwrap(),
        vec![child]
    );
}

#[tokio::test]
async fn descendants_are_breadth_first_sorted_and_cycle_safe() {
    let store = KogwistarAgentGraphStore::new(backend(), "workspace-a");
    let root = thread_id(20);
    let earlier = thread_id(21);
    let later = thread_id(22);
    let closed_grandchild = thread_id(23);
    let open_grandchild = thread_id(24);

    for (parent, child, status) in [
        (root, later, ThreadSpawnEdgeStatus::Open),
        (root, earlier, ThreadSpawnEdgeStatus::Open),
        (earlier, open_grandchild, ThreadSpawnEdgeStatus::Open),
        (later, closed_grandchild, ThreadSpawnEdgeStatus::Closed),
        (open_grandchild, root, ThreadSpawnEdgeStatus::Open),
    ] {
        store
            .upsert_thread_spawn_edge(parent, child, status)
            .await
            .unwrap();
    }

    assert_eq!(
        store
            .list_thread_spawn_descendants(root, None)
            .await
            .unwrap(),
        vec![earlier, later, closed_grandchild, open_grandchild]
    );
    assert_eq!(
        store
            .list_thread_spawn_descendants(root, Some(ThreadSpawnEdgeStatus::Open))
            .await
            .unwrap(),
        vec![earlier, later, open_grandchild]
    );
    assert_eq!(
        store
            .list_thread_spawn_descendants(root, Some(ThreadSpawnEdgeStatus::Closed))
            .await
            .unwrap(),
        Vec::new()
    );
}

#[tokio::test]
async fn graph_records_are_workspace_isolated() {
    let backend = backend();
    let first = KogwistarAgentGraphStore::new(backend.clone(), "workspace-a");
    let second = KogwistarAgentGraphStore::new(backend, "workspace-b");
    let parent = thread_id(30);
    let child = thread_id(31);

    first
        .upsert_thread_spawn_edge(parent, child, ThreadSpawnEdgeStatus::Open)
        .await
        .unwrap();

    assert_eq!(
        first
            .list_thread_spawn_children(parent, None)
            .await
            .unwrap(),
        vec![child]
    );
    assert!(
        second
            .list_thread_spawn_children(parent, None)
            .await
            .unwrap()
            .is_empty()
    );
}
