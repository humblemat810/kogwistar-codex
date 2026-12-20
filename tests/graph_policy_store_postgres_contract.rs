//! PostgreSQL-backed GraphPolicyStore integration tests (CODECX-10).

mod postgres_common;

use postgres_common::postgres_backend;
use std::collections::BTreeSet;
use std::sync::Arc;
use kogwistar_agent::policy_store::PolicyStore;
use kogwistar_agent::security::{Capability, Operation, Principal, PrincipalKind};
use kogwistar_agent::policy_store::PolicyBroker;
use kogwistar_codex::GraphPolicyStore;

#[tokio::test(flavor = "multi_thread")]
async fn policy_store_delegation_persists_across_fresh_store_instance() {
    let store1 = postgres_backend().await;
    let policy_store = Arc::new(GraphPolicyStore::new(store1.clone(), "workspace-policy-test"));
    let broker = PolicyBroker::new("policy-pg-test", 4, Arc::clone(&policy_store)).unwrap();
    
    let owner = Principal::new("codex:user", PrincipalKind::User).unwrap();
    let worker = Principal::new("codex:worker", PrincipalKind::Service).unwrap();
    let capability = Capability::new("document.parse", "kogwistar:attachment:test", Operation::Write).unwrap();
    
    broker.grant(&owner, std::slice::from_ref(&capability));
    let delegation = broker
        .create_delegation(owner.clone(), worker.clone(), BTreeSet::from([capability.clone()]), None, None)
        .unwrap();
    
    drop(store1);
    
    let store2 = postgres_backend().await;
    let restored_policy_store = Arc::new(GraphPolicyStore::new(store2.clone(), "workspace-policy-test"));
    let restored_broker = PolicyBroker::new("policy-pg-test", 4, Arc::clone(&restored_policy_store)).unwrap();
    
    let decision = restored_broker.authorize(kogwistar_agent::security::AuthorizationRequest {
        principal: worker.clone(),
        capability: capability.clone(),
        delegation: Some(delegation.clone()),
        request_id: "restore-request".to_owned(),
    });
    assert!(decision.allowed);
    
    let persisted = restored_policy_store.delegation(&delegation.delegation_id).unwrap();
    assert_eq!(persisted.delegation_id, delegation.delegation_id);
    assert_eq!(persisted.delegator_id, owner.principal_id);
    assert_eq!(persisted.delegate_id, worker.principal_id);
}
