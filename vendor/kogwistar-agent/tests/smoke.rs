use kogwistar_agent::policy_store::{MemoryPolicyStore, PolicyBroker};
use kogwistar_agent::security::{
    AuthorizationRequest, Capability, Operation, Principal, PrincipalKind,
};
use std::sync::Arc;

#[test]
fn native_broker_fails_closed() {
    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
    let request = AuthorizationRequest {
        principal: Principal::new("user", PrincipalKind::User).unwrap(),
        capability: Capability::new("graph.read", "graph", Operation::Read).unwrap(),
        delegation: None,
        request_id: "request".to_owned(),
    };
    let decision = broker.authorize(request);
    assert!(!decision.allowed);
}
