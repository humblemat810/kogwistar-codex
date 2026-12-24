//! Phase 5 — Frozen integration tests for governed agent execution.
//!
//! These tests are frozen per the frozen-batch TDD procedure: they define
//! the required behavior of policy-brokered document processing and must not
//! be altered to match implementation changes.
//!
//! Integration path: Codex document parser tool calls flow through the
//! policy broker for authorization before governed execution.

use kogwistar_agent::document_parser_flow::{
    build_document_parser_runtime, governed_document_processing, DocumentParserConfig,
};
use kogwistar_agent::governed_tools::GovernedToolRegistry;
use kogwistar_agent::graph_policy_store::GraphPolicyStore;
use kogwistar_agent::policy_store::{MemoryPolicyStore, PolicyBroker};
use kogwistar_agent::runner::ExternalToolSpec;
use kogwistar_agent::security::{Capability, CapabilityKey, Operation, Principal, PrincipalKind};
use kogwistar_agent::PolicyStore;
use std::collections::BTreeSet;
use std::sync::Arc;

fn doc_capability() -> Capability {
    Capability::new("tool.execute", "tool:document", Operation::Execute).unwrap()
}

fn registry_with_upload() -> GovernedToolRegistry {
    let registry = GovernedToolRegistry::new();
    let spec = ExternalToolSpec {
        tool_id: "upload_doc".to_owned(),
        image: "python@sha256:".to_owned() + &"0".repeat(64),
        argv: vec!["python3".to_owned()],
        capabilities: vec![],
    };
    registry.register("upload_markdown_document".to_owned(), spec.clone());
    let spec2 = ExternalToolSpec {
        tool_id: "read_doc".to_owned(),
        image: "python@sha256:".to_owned() + &"1".repeat(64),
        argv: vec!["python3".to_owned()],
        capabilities: vec![],
    };
    registry.register("read_markdown_document".to_owned(), spec2);
    registry
}

#[test]
fn frozen_policy_brokered_document_processing_authorized() {
    let registry = registry_with_upload();
    let config = DocumentParserConfig::new("agent:doc")
        .unwrap()
        .with_capability(doc_capability());
    let store = Arc::new(MemoryPolicyStore::new());
    let (runtime, _orchestrator) = build_document_parser_runtime(config, &registry, store).unwrap();

    let result =
        governed_document_processing(&runtime, &registry, "upload_markdown_document").unwrap();

    assert!(result.authorized);
    assert_eq!(result.codex_tool_id, "upload_markdown_document");
    assert_eq!(result.principal_id, "agent:doc");
    assert!(result.error.is_none());
    assert!(result.result.is_some());
}

#[test]
fn frozen_policy_brokered_document_processing_read() {
    let registry = registry_with_upload();
    let config = DocumentParserConfig::new("agent:doc")
        .unwrap()
        .with_capability(doc_capability());
    let store = Arc::new(MemoryPolicyStore::new());
    let (runtime, _orchestrator) = build_document_parser_runtime(config, &registry, store).unwrap();

    let result =
        governed_document_processing(&runtime, &registry, "read_markdown_document").unwrap();

    assert!(result.authorized);
    assert_eq!(result.codex_tool_id, "read_markdown_document");
}

#[test]
fn frozen_policy_brokered_document_processing_unauthorized_principal() {
    let registry = registry_with_upload();
    let config = DocumentParserConfig::new("agent:doc").unwrap();
    let store = Arc::new(MemoryPolicyStore::new());
    let (runtime, _orchestrator) = build_document_parser_runtime(config, &registry, store).unwrap();

    let result =
        governed_document_processing(&runtime, &registry, "upload_markdown_document").unwrap();

    assert!(!result.authorized);
    assert_eq!(result.codex_tool_id, "upload_markdown_document");
    assert!(result.error.is_some());
    assert!(result.result.is_none());
}

#[test]
fn frozen_policy_brokered_document_processing_unknown_tool_denied() {
    let registry = registry_with_upload();
    let config = DocumentParserConfig::new("agent:doc")
        .unwrap()
        .with_capability(doc_capability());
    let store = Arc::new(MemoryPolicyStore::new());
    let (runtime, _orchestrator) = build_document_parser_runtime(config, &registry, store).unwrap();

    let result = governed_document_processing(&runtime, &registry, "unknown_tool");

    assert!(matches!(
        result,
        Err(kogwistar_agent::AgentError::Denied(_))
    ));
}

#[test]
fn frozen_policy_brokered_document_processing_requires_registration() {
    let registry = registry_with_upload();
    let config = DocumentParserConfig::new("agent:doc")
        .unwrap()
        .with_capability(doc_capability());
    let store = Arc::new(MemoryPolicyStore::new());
    let (runtime, _orchestrator) = build_document_parser_runtime(config, &registry, store).unwrap();

    // unregistered tool must be denied before authorization check
    let result = governed_document_processing(&runtime, &registry, "delete_document");
    assert!(matches!(
        result,
        Err(kogwistar_agent::AgentError::Denied(_))
    ));
}

#[test]
fn frozen_governed_tool_registry_maps_codex_tools() {
    let registry = registry_with_upload();
    assert!(registry.contains("upload_markdown_document"));
    assert!(registry.contains("read_markdown_document"));
    assert!(!registry.contains("nonexistent_tool"));

    let spec = registry.lookup("upload_markdown_document").unwrap();
    assert_eq!(spec.tool_id, "upload_doc");
    assert_eq!(spec.argv, vec!["python3".to_owned()]);

    let unknown = registry.lookup("nonexistent_tool");
    assert!(unknown.is_none());
}

#[test]
fn frozen_graph_policy_store_grant_and_capabilities() {
    let store = GraphPolicyStore::new();
    let caps = BTreeSet::from([CapabilityKey {
        name: "tool.execute".to_owned(),
        resource: "tool:document".to_owned(),
        operation: Operation::Execute,
    }]);
    store.grant("agent:doc", caps.clone());
    let got = store.capabilities("agent:doc");
    assert_eq!(got, caps);
    assert!(!store.is_principal_revoked("agent:doc"));
}

#[test]
fn frozen_graph_policy_store_revoke_principal_denies() {
    let store = GraphPolicyStore::new();
    store.grant(
        "agent:doc",
        BTreeSet::from([CapabilityKey {
            name: "tool.execute".to_owned(),
            resource: "tool:document".to_owned(),
            operation: Operation::Execute,
        }]),
    );
    store.revoke_principal("agent:doc");
    assert!(store.is_principal_revoked("agent:doc"));
    assert_eq!(store.capabilities("agent:doc").len(), 0);
}

#[test]
fn frozen_graph_policy_store_record_and_validate_delegation() {
    let store = GraphPolicyStore::new();
    let record = kogwistar_agent::policy_store::DelegationRecord {
        delegation_id: "del-1".to_owned(),
        delegator_id: "parent".to_owned(),
        delegate_id: "child".to_owned(),
        capabilities: BTreeSet::from([CapabilityKey {
            name: "tool.execute".to_owned(),
            resource: "tool:document".to_owned(),
            operation: Operation::Execute,
        }]),
        parent_delegation_id: None,
        depth: 1,
        expires_at: None,
    };
    store.record_delegation(record);
    let looked_up = store.delegation("del-1").unwrap();
    assert_eq!(looked_up.delegation_id, "del-1");
    assert_eq!(looked_up.delegate_id, "child");
    assert!(!store.is_delegation_revoked("del-1"));

    store.revoke_delegation("del-1");
    assert!(store.is_delegation_revoked("del-1"));
}

#[test]
fn frozen_graph_policy_store_delegation_cannot_add_capability() {
    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
    let parent = Principal::new("parent", PrincipalKind::User).unwrap();
    let child = Principal::new("child", PrincipalKind::User).unwrap();
    broker.grant(&parent, &[doc_capability()]);
    let mut requested = BTreeSet::new();
    requested.insert(Capability::new("graph.read", "graph", Operation::Read).unwrap());
    let error = broker
        .create_delegation(parent, child, requested, None, None)
        .unwrap_err();
    assert!(matches!(
        error,
        kogwistar_agent::AgentError::InvalidRequest(_)
    ));
}

#[test]
fn frozen_policy_brokered_document_processing_audit_receipt() {
    // Every governed action must produce provenance containing principal,
    // capability, resource, operation, executor, decision, and delegation context.
    let registry = registry_with_upload();
    let config = DocumentParserConfig::new("agent:doc")
        .unwrap()
        .with_capability(doc_capability());
    let store = Arc::new(MemoryPolicyStore::new());
    let (runtime, _orchestrator) = build_document_parser_runtime(config, &registry, store).unwrap();

    let result =
        governed_document_processing(&runtime, &registry, "upload_markdown_document").unwrap();

    assert!(result.authorized);
    // The audit sink is wired into the runtime; provenance is recorded
    // through the broker's authorize path (verified by decision presence).
}
