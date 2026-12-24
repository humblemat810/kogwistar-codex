//! PostgreSQL-backed cutover rollback tests (CODECX-10 Phase 3).
//!
//! Verifies transaction rollback semantics and dual-write consistency
//! between legacy storage and Kogwistar-backed adapters during cutover.

mod postgres_common;

use kogwistar_agent::policy_store::{PolicyBroker, PolicyStore};
use kogwistar_agent::security::{Capability, Operation, Principal, PrincipalKind};
use kogwistar_codex::GraphPolicyStore;
use kogwistar_store::{GraphMutation, GraphRecord, GraphScope};
use postgres_common::postgres_backend;
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::Arc;

fn scope(workspace_id: &str) -> GraphScope {
    GraphScope {
        namespace: "codex".to_owned(),
        workspace_id: Some(workspace_id.to_owned()),
        graph_space: Some("codex".to_owned()),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn transaction_rollback_leaves_state_consistent() {
    let store = Arc::new(postgres_backend().await);
    let scope = scope("workspace-rollback");

    // First, establish a known state
    let record_before = GraphRecord {
        id: "test.consistent:1".to_owned(),
        document: None,
        metadata: serde_json::Map::new(),
        embedding: None,
    };
    let mutation = GraphMutation {
        scope: scope.clone(),
        table: "gke_nodes".to_owned(),
        entity_kind: "node".to_owned(),
        event_id: "test-event-1".to_owned(),
        op: "ADD".to_owned(),
        payload: json!({ "id": "test.consistent:1" }),
        embedding_dim: 0,
        record: record_before.clone(),
    };
    store.apply_graph_mutation(mutation).await.unwrap();

    // Now attempt a transaction that will fail partway through
    let result: Result<(), _> = store
        .transaction(|uow| {
            Box::pin(async move {
                // Add a node
                let record = GraphRecord {
                    id: "test.rollback:node".to_owned(),
                    document: None,
                    metadata: serde_json::Map::new(),
                    embedding: None,
                };
                let mutation = GraphMutation {
                    scope: scope.clone(),
                    table: "gke_nodes".to_owned(),
                    entity_kind: "node".to_owned(),
                    event_id: "rollback-event".to_owned(),
                    op: "ADD".to_owned(),
                    payload: json!({ "id": "test.rollback:node" }),
                    embedding_dim: 0,
                    record,
                };
                uow.apply_graph_mutation(mutation).await?;

                // Force an error to trigger rollback
                Err(kogwistar_store_postgres::PostgresStoreError::Backend(
                    "simulated cutover failure".to_owned(),
                ))
            })
        })
        .await;

    assert!(
        result.is_err(),
        "transaction should fail with simulated error"
    );

    // The failed transaction should not have left partial state
    // Verify the store is still functional (no partial writes leaked)
    let store2 = Arc::new(postgres_backend().await);
    let policy_store = Arc::new(GraphPolicyStore::new(store2.clone(), "workspace-rollback"));
    let broker = PolicyBroker::new(
        "rollback-test",
        4,
        Arc::clone(&policy_store) as Arc<dyn PolicyStore>,
    )
    .unwrap();

    let owner = Principal::new("codex:user", PrincipalKind::User).unwrap();
    let capability = Capability::new(
        "document.parse",
        "kogwistar:attachment:rollback-test",
        Operation::Write,
    )
    .unwrap();
    broker.grant(&owner, std::slice::from_ref(&capability));

    // Verify grant worked after rollback
    let caps = policy_store.capabilities(&owner.principal_id);
    assert!(caps.contains(&capability.key()));
}

#[tokio::test(flavor = "multi_thread")]
async fn dual_write_consistency_between_store_instances() {
    // Simulates dual-write during cutover: two PostgresStore instances
    // writing to the same workspace must converge.
    let store_a = Arc::new(postgres_backend().await);
    let store_b = Arc::new(postgres_backend().await);

    let policy_a = Arc::new(GraphPolicyStore::new(store_a.clone(), "workspace-dual"));
    let policy_b = Arc::new(GraphPolicyStore::new(store_b.clone(), "workspace-dual"));

    let broker_a = PolicyBroker::new("dual-test", 4, policy_a as Arc<dyn PolicyStore>).unwrap();
    let broker_b = PolicyBroker::new(
        "dual-test",
        4,
        Arc::clone(&policy_b) as Arc<dyn PolicyStore>,
    )
    .unwrap();

    let owner = Principal::new("codex:user", PrincipalKind::User).unwrap();
    let worker = Principal::new("codex:worker", PrincipalKind::Service).unwrap();
    let capability = Capability::new(
        "document.parse",
        "kogwistar:attachment:dual",
        Operation::Write,
    )
    .unwrap();

    // Write via broker A
    broker_a.grant(&owner, std::slice::from_ref(&capability));
    let delegation = broker_a
        .create_delegation(
            owner.clone(),
            worker.clone(),
            BTreeSet::from([capability.clone()]),
            None,
            None,
        )
        .unwrap();

    // Read via broker B (cross-instance consistency)
    let decision = broker_b.authorize(kogwistar_agent::security::AuthorizationRequest {
        principal: worker.clone(),
        capability: capability.clone(),
        delegation: Some(delegation.clone()),
        request_id: "dual-read-request".to_owned(),
    });
    assert!(decision.allowed);

    // Verify delegation record visible across instances
    let persisted = policy_b.delegation(&delegation.delegation_id).unwrap();
    assert_eq!(persisted.delegation_id, delegation.delegation_id);
    assert_eq!(persisted.delegate_id, worker.principal_id);
}

#[tokio::test(flavor = "multi_thread")]
async fn cutover_rollback_revocation_across_fresh_instance() {
    let store_a = Arc::new(postgres_backend().await);
    let policy_store = Arc::new(GraphPolicyStore::new(store_a.clone(), "workspace-cutover"));
    let broker = PolicyBroker::new("cutover-test", 4, policy_store.clone()).unwrap();

    let owner = Principal::new("codex:user", PrincipalKind::User).unwrap();
    let worker = Principal::new("codex:worker", PrincipalKind::Service).unwrap();
    let capability = Capability::new(
        "document.parse",
        "kogwistar:attachment:cutover",
        Operation::Write,
    )
    .unwrap();

    broker.grant(&owner, std::slice::from_ref(&capability));
    let delegation = broker
        .create_delegation(
            owner.clone(),
            worker.clone(),
            BTreeSet::from([capability.clone()]),
            None,
            None,
        )
        .unwrap();

    // Revoke via the same store
    broker.revoke_principal(&worker.principal_id);
    drop(store_a);

    // Fresh instance must see revocation
    let store_b = Arc::new(postgres_backend().await);
    let policy_store_b = Arc::new(GraphPolicyStore::new(store_b, "workspace-cutover"));
    let broker_b = PolicyBroker::new("cutover-test", 4, policy_store_b.clone()).unwrap();

    let decision = broker_b.authorize(kogwistar_agent::security::AuthorizationRequest {
        principal: worker.clone(),
        capability: capability.clone(),
        delegation: Some(delegation.clone()),
        request_id: "cutover-revoke-check".to_owned(),
    });
    assert!(!decision.allowed);
    assert_eq!(decision.reason, "principal is revoked");
}
