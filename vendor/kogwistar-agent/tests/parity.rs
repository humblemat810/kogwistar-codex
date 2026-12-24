use chrono::{Duration, Utc};
use kogwistar_agent::admission::{ToolCallable, ToolDescriptor};
use kogwistar_agent::audit::{AuditOutboxCursor, AuditSink, SQLiteAuditSink};
use kogwistar_agent::cli;
use kogwistar_agent::core_adapter::to_core_profile;
use kogwistar_agent::credentials::{CredentialStore, SQLiteCredentialStore};
use kogwistar_agent::execution::{DockerExecutor, DockerPolicy, ExternalExecutionRequest};
use kogwistar_agent::mcp_boundary::{McpGateway, McpInvocation, McpServerDescriptor};
use kogwistar_agent::policy_store::{MemoryPolicyStore, PolicyBroker, SQLitePolicyStore};
use kogwistar_agent::runtime::AgentRuntime;
use kogwistar_agent::security::{AuthorizationDecision, EventOutcome, EventPhase};
use kogwistar_agent::security::{
    AuthorizationRequest, Capability, Operation, Principal, PrincipalKind, ProvenanceEvent,
};
use kogwistar_agent::PolicyStore;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

#[test]
fn core_adapter_projects_agent_authority_without_granting_it() {
    let principal = Principal::new("agent", PrincipalKind::Agent).unwrap();
    let capabilities = [
        Capability::new("tool.execute", "tool", Operation::Execute).unwrap(),
        Capability::new("graph.read", "graph", Operation::Read).unwrap(),
    ];
    let profile = to_core_profile(&principal, " workflow ", &capabilities, " default ").unwrap();
    assert_eq!(profile.agent_id, "agent");
    assert_eq!(profile.workflow_id, "workflow");
    assert_eq!(profile.model_profile, "default");
    assert_eq!(
        profile.requested_tool_capabilities,
        vec!["graph.read".to_owned(), "tool.execute".to_owned()]
    );
    assert!(profile.acl_required);

    let user = Principal::new("user", PrincipalKind::User).unwrap();
    assert!(to_core_profile(&user, "workflow", &capabilities, "default").is_err());
}

#[test]
fn static_review_matches_repository_boundary() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    for document in [
        "docs/security_model.md",
        "docs/security_review_report.md",
        "docs/hostile_security_review_prompt.md",
        "docs/security_controls.yml",
    ] {
        let path = root.join(document);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, "").unwrap();
    }
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/runtime.py"), "").unwrap();
    write_pyproject(root, "kogwistar==0.8.6");

    let findings = kogwistar_agent::review::run_static_review(root).unwrap();
    assert_eq!(findings.len(), 7);
    assert!(kogwistar_agent::review::static_review_passes(&findings));

    write_pyproject(root, "kogwistar>=0.8.6");
    let findings = kogwistar_agent::review::run_static_review(root).unwrap();
    assert!(!kogwistar_agent::review::static_review_passes(&findings));

    std::fs::write(
        root.join("src/runtime.py"),
        "importlib.import_module(\"os\")",
    )
    .unwrap();
    write_pyproject(root, "kogwistar");
    let findings = kogwistar_agent::review::run_static_review(root).unwrap();
    assert!(!kogwistar_agent::review::static_review_passes(&findings));
}

#[test]
fn cli_audit_verify_reports_missing_and_empty_chains() {
    let arguments = [
        "audit".to_owned(),
        "verify".to_owned(),
        "audit.sqlite".to_owned(),
    ];
    let command = cli::parse_command(&arguments).unwrap();
    assert_eq!(
        command,
        cli::Command::AuditVerify(cli::AuditVerifyArgs {
            path: "audit.sqlite".to_owned(),
            expected_head: None,
            json: false,
        })
    );

    let missing = cli::AuditVerifyArgs {
        path: "does-not-exist.sqlite".to_owned(),
        expected_head: None,
        json: false,
    };
    let state = cli::audit_verify(&missing).unwrap();
    assert!(!state.valid);
    assert_eq!(state.head_digest, None);

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("audit.sqlite");
    SQLiteAuditSink::new(&path).unwrap();
    let args = cli::AuditVerifyArgs {
        path: path.display().to_string(),
        expected_head: None,
        json: false,
    };
    let state = cli::audit_verify(&args).unwrap();
    assert!(state.valid);
    assert_eq!(state.head_digest, None);
}

#[test]
fn policy_revision_changes_after_mutation() {
    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
    assert_eq!(broker.policy_revision(), "initial");
    broker.grant(&principal("agent:main"), &[capability()]);
    assert_eq!(broker.policy_revision(), "initial:1");
    broker.revoke_principal("agent:main");
    assert_eq!(broker.policy_revision(), "initial:2");
}

#[test]
fn allowed_authorization_uses_python_reference_reason() {
    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
    let user = principal("agent:main");
    broker.grant(&user, &[capability()]);
    let decision = broker.authorize(AuthorizationRequest {
        principal: user,
        capability: capability(),
        delegation: None,
        request_id: "request".to_owned(),
    });
    assert!(decision.allowed);
    assert_eq!(decision.reason, "explicit capability grant");
}

#[test]
fn revoked_principal_is_denied() {
    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
    let user = principal("agent:main");
    broker.grant(&user, &[capability()]);
    broker.revoke_principal(&user.principal_id);
    let decision = broker.authorize(AuthorizationRequest {
        principal: user,
        capability: capability(),
        delegation: None,
        request_id: "request".to_owned(),
    });
    assert!(!decision.allowed);
    assert_eq!(decision.reason, "principal is revoked");
}

#[test]
fn expired_delegation_is_rejected() {
    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
    let parent = principal("agent:main");
    let child = principal("agent:review");
    broker.grant(&parent, &[capability()]);
    broker.grant(&child, &[capability()]);
    let delegation = broker
        .create_delegation(
            parent,
            child.clone(),
            BTreeSet::from([capability()]),
            None,
            Some(Utc::now() - Duration::seconds(1)),
        )
        .unwrap();
    let decision = broker.authorize(AuthorizationRequest {
        principal: child,
        capability: capability(),
        delegation: Some(delegation),
        request_id: "request".to_owned(),
    });
    assert!(!decision.allowed);
    assert_eq!(decision.reason, "delegation chain is revoked or expired");
}

#[test]
fn forged_delegation_record_is_rejected() {
    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
    let parent = principal("agent:main");
    let child = principal("agent:review");
    broker.grant(&parent, &[capability()]);
    let forged = kogwistar_agent::security::Delegation {
        delegation_id: "never-issued".to_owned(),
        delegator: parent,
        delegate: child.clone(),
        capabilities: BTreeSet::from([capability()]),
        parent_delegation_id: None,
        expires_at: None,
        depth: 1,
    };
    let decision = broker.authorize(AuthorizationRequest {
        principal: child,
        capability: capability(),
        delegation: Some(forged),
        request_id: "request".to_owned(),
    });
    assert!(!decision.allowed);
    assert_eq!(decision.reason, "delegation is not registered");
}

#[test]
fn revoking_parent_delegation_invalidates_child_chain() {
    let broker = PolicyBroker::new("initial", 3, Arc::new(MemoryPolicyStore::new())).unwrap();
    let parent = principal("agent:main");
    let middle = principal("agent:review");
    let child = principal("tool:reader");
    broker.grant(&parent, &[capability()]);
    let first = broker
        .create_delegation(
            parent,
            middle.clone(),
            BTreeSet::from([capability()]),
            None,
            None,
        )
        .unwrap();
    let second = broker
        .create_delegation(
            middle,
            child.clone(),
            BTreeSet::from([capability()]),
            Some(&first),
            None,
        )
        .unwrap();
    broker.revoke_delegation(&first);
    let decision = broker.authorize(AuthorizationRequest {
        principal: child,
        capability: capability(),
        delegation: Some(second),
        request_id: "request".to_owned(),
    });
    assert!(!decision.allowed);
    assert_eq!(decision.reason, "delegation chain is revoked or expired");
}

#[test]
fn delegation_cycle_fails_closed() {
    let store = Arc::new(MemoryPolicyStore::new()) as Arc<dyn PolicyStore>;
    store.grant("agent:main", BTreeSet::from([capability().key()]));
    let record_capabilities = BTreeSet::from([capability().key()]);
    store.record_delegation(kogwistar_agent::policy_store::DelegationRecord {
        delegation_id: "cycle-a".to_owned(),
        delegator_id: "agent:main".to_owned(),
        delegate_id: "agent:child".to_owned(),
        capabilities: record_capabilities.clone(),
        parent_delegation_id: Some("cycle-b".to_owned()),
        depth: 1,
        expires_at: None,
    });
    store.record_delegation(kogwistar_agent::policy_store::DelegationRecord {
        delegation_id: "cycle-b".to_owned(),
        delegator_id: "agent:child".to_owned(),
        delegate_id: "agent:main".to_owned(),
        capabilities: record_capabilities,
        parent_delegation_id: Some("cycle-a".to_owned()),
        depth: 2,
        expires_at: None,
    });
    let broker = PolicyBroker::new("initial", 3, Arc::clone(&store)).unwrap();
    let forged = kogwistar_agent::security::Delegation {
        delegation_id: "cycle-a".to_owned(),
        delegator: principal("agent:main"),
        delegate: principal("agent:child"),
        capabilities: BTreeSet::from([capability()]),
        parent_delegation_id: Some("cycle-b".to_owned()),
        expires_at: None,
        depth: 1,
    };
    let decision = broker.authorize(AuthorizationRequest {
        principal: forged.delegate.clone(),
        capability: capability(),
        delegation: Some(forged),
        request_id: "request".to_owned(),
    });
    assert!(!decision.allowed);
    assert_eq!(decision.reason, "delegation chain is revoked or expired");
}

#[test]
fn expired_parent_cannot_mint_child_delegation() {
    let broker = PolicyBroker::new("initial", 3, Arc::new(MemoryPolicyStore::new())).unwrap();
    let parent = principal("agent:main");
    let middle = principal("agent:review");
    let child = principal("tool:reader");
    broker.grant(&parent, &[capability()]);
    let first = broker
        .create_delegation(
            parent,
            middle.clone(),
            BTreeSet::from([capability()]),
            None,
            Some(Utc::now() - Duration::seconds(1)),
        )
        .unwrap();
    let error = broker
        .create_delegation(
            middle,
            child,
            BTreeSet::from([capability()]),
            Some(&first),
            None,
        )
        .unwrap_err();
    assert!(matches!(error, kogwistar_agent::AgentError::Denied(_)));
    assert!(error.to_string().contains("inactive parent"));
}

#[test]
fn broker_creates_only_attenuated_delegation() {
    let broker = PolicyBroker::new("initial", 2, Arc::new(MemoryPolicyStore::new())).unwrap();
    let parent = principal("agent:main");
    let child = principal("agent:review");
    broker.grant(&parent, &[capability()]);
    let delegation = broker
        .create_delegation(
            parent.clone(),
            child.clone(),
            BTreeSet::from([capability()]),
            None,
            None,
        )
        .unwrap();
    assert_eq!(delegation.delegate, child);
    assert_eq!(delegation.depth, 1);
    let expanded =
        BTreeSet::from([
            Capability::new("repository.write", "repo:example", Operation::Write).unwrap(),
        ]);
    let error = broker
        .create_delegation(parent, child, expanded, None, None)
        .unwrap_err();
    assert!(error.to_string().contains("cannot expand"));
}

#[test]
fn revoked_delegator_cannot_delegate() {
    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
    let parent = principal("agent:main");
    broker.grant(&parent, &[capability()]);
    broker.revoke_principal(&parent.principal_id);
    let error = broker
        .create_delegation(
            parent,
            principal("agent:review"),
            BTreeSet::from([capability()]),
            None,
            None,
        )
        .unwrap_err();
    assert!(error.to_string().contains("revoked delegator"));
}

#[test]
fn delegation_contract_validates_identity_and_depth() {
    let user = principal("agent:main");
    let error = kogwistar_agent::security::Delegation::new(
        "delegation",
        user.clone(),
        user,
        BTreeSet::new(),
        None,
        None,
        1,
    )
    .unwrap_err();
    assert!(error.to_string().contains("must differ"));

    let error = kogwistar_agent::security::Delegation::new(
        "delegation",
        principal("agent:main"),
        principal("agent:review"),
        BTreeSet::new(),
        None,
        None,
        0,
    )
    .unwrap_err();
    assert!(error.to_string().contains("depth must be positive"));
}

#[test]
fn untrusted_output_contract_validates_provenance_ids() {
    let output = kogwistar_agent::security::UntrustedOutput::new(
        principal("tool:reader"),
        "external output".to_owned(),
        "execution",
        "event",
    )
    .unwrap();
    assert_eq!(
        output.content_digest(),
        kogwistar_agent::security::UntrustedOutput::content_digest(&output)
    );
    assert!(output.context_record()["trust"] == "untrusted");

    let error = kogwistar_agent::security::UntrustedOutput::new(
        principal("tool:reader"),
        String::new(),
        " ",
        "event",
    )
    .unwrap_err();
    assert!(error.to_string().contains("execution_id"));
}

#[test]
fn admission_requires_core_trust_and_signed_release() {
    let verifier = Arc::new(kogwistar_agent::admission::ReleaseVerifier::new(&[7; 32]).unwrap());
    let digest = kogwistar_agent::admission::TrustedToolRegistry::digest_source(b"source");
    let capabilities =
        BTreeSet::from([Capability::new("tool.execute", "tool:tool", Operation::Execute).unwrap()]);
    let external = ToolDescriptor::new(
        "external",
        "1.0",
        kogwistar_agent::admission::ToolTrust::External,
        &digest,
        capabilities.clone(),
    );
    assert!(external.is_err());

    let descriptor = ToolDescriptor::new(
        "tool",
        "1.0",
        kogwistar_agent::admission::ToolTrust::Core,
        &digest,
        capabilities,
    )
    .unwrap();
    let registry = Arc::new(kogwistar_agent::admission::TrustedToolRegistry::new());
    let unsigned = kogwistar_agent::admission::SignedToolRelease {
        descriptor: descriptor.clone(),
        signature: "invalid".to_owned(),
    };
    assert!(registry
        .register_signed_builtin(unsigned.clone(), Arc::new(TestTool), &verifier, b"source")
        .is_err());
    let signed = kogwistar_agent::admission::SignedToolRelease {
        signature: verifier.sign_for_testing(&unsigned),
        ..unsigned
    };
    registry
        .register_signed_builtin(signed, Arc::new(TestTool), &verifier, b"source")
        .unwrap();
    assert!(registry.get("tool").is_ok());
}

#[test]
fn image_admission_requires_signed_immutable_release_and_stable_binding() {
    let verifier = Arc::new(kogwistar_agent::admission::ReleaseVerifier::new(&[7; 32]).unwrap());
    let admission = kogwistar_agent::admission::ImageAdmission::new(verifier.clone());
    let image = "registry.example/app@sha256:".to_owned() + &"a".repeat(64);
    let mutable =
        kogwistar_agent::admission::SignedImageRelease::new("registry.example/app:latest", "", "");
    assert!(mutable.is_err());

    let unsigned =
        kogwistar_agent::admission::SignedImageRelease::new(&image, "invalid", "tool").unwrap();
    assert!(admission.admit(unsigned.clone()).is_err());
    let signed = kogwistar_agent::admission::SignedImageRelease {
        signature: verifier.sign_image_for_testing(&unsigned),
        ..unsigned
    };
    admission.admit(signed.clone()).unwrap();
    assert!(admission.is_admitted(&image, Some("tool")));
    assert!(!admission.is_admitted(&image, Some("other")));

    let rebound = kogwistar_agent::admission::SignedImageRelease::new(&image, "", "other").unwrap();
    let rebound = kogwistar_agent::admission::SignedImageRelease {
        signature: verifier.sign_image_for_testing(&rebound),
        ..rebound
    };
    assert!(admission.admit(rebound).is_err());
}

#[test]
fn artifact_admission_binds_signed_immutable_digest() {
    let verifier = Arc::new(kogwistar_agent::admission::ReleaseVerifier::new(&[7; 32]).unwrap());
    let admission = kogwistar_agent::admission::ArtifactAdmission::new(verifier.clone());
    let digest = "a".repeat(64);
    let capabilities =
        BTreeSet::from([Capability::new("tool.execute", "tool:tool", Operation::Execute).unwrap()]);
    let manifest = kogwistar_agent::admission::ArtifactManifest::new(
        kogwistar_agent::admission::ArtifactKind::Oci,
        "artifact",
        "1.0",
        &digest,
        "tool",
        capabilities,
        "signer",
        "invalid",
    )
    .unwrap();
    assert!(admission.admit(manifest.clone()).is_err());
    let signed = kogwistar_agent::admission::ArtifactManifest {
        signature: verifier.sign_artifact_for_testing(&manifest),
        ..manifest
    };
    admission.admit(signed.clone()).unwrap();
    assert!(admission.is_admitted(&digest, Some("tool")));
    assert!(!admission.is_admitted(&digest, Some("other")));

    let rebound = kogwistar_agent::admission::ArtifactManifest::new(
        kogwistar_agent::admission::ArtifactKind::Oci,
        "other-artifact",
        "1.0",
        &digest,
        "tool",
        BTreeSet::new(),
        "signer",
        "",
    )
    .unwrap();
    let rebound = kogwistar_agent::admission::ArtifactManifest {
        signature: verifier.sign_artifact_for_testing(&rebound),
        ..rebound
    };
    assert!(admission.admit(rebound).is_err());
}

fn write_pyproject(root: &std::path::Path, dependency: &str) {
    let mut contents = String::from("[project]");
    contents.push(char::from_u32(10).unwrap());
    contents.push_str("dependencies = [\"");
    contents.push_str(dependency);
    contents.push_str("\"]");
    std::fs::write(root.join("pyproject.toml"), contents).unwrap();
}

fn capability() -> Capability {
    Capability::new("graph.read", "graph", Operation::Read).unwrap()
}

fn principal(id: &str) -> Principal {
    Principal::new(id, PrincipalKind::User).unwrap()
}

fn tool_principal(id: &str) -> Principal {
    Principal::new(&format!("tool:{id}"), PrincipalKind::Tool).unwrap()
}

struct TestTool;

impl ToolCallable for TestTool {
    fn call(
        &self,
        arguments: serde_json::Value,
    ) -> Result<serde_json::Value, kogwistar_agent::AgentError> {
        Ok(arguments)
    }
}

#[test]
fn native_policy_fails_closed_without_python() {
    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
    let request = AuthorizationRequest {
        principal: principal("user"),
        capability: capability(),
        delegation: None,
        request_id: "request".to_owned(),
    };
    let decision = broker.authorize(request);
    assert!(!decision.allowed);
    assert_eq!(decision.reason, "capability is not explicitly granted");
}

#[test]
fn delegation_cannot_add_capability() {
    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
    broker.grant(&principal("parent"), &[capability()]);
    let requested =
        BTreeSet::from([Capability::new("tool.execute", "tool", Operation::Execute).unwrap()]);
    let error = broker
        .create_delegation(
            principal("parent"),
            principal("child"),
            requested,
            None,
            None,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        kogwistar_agent::AgentError::InvalidRequest(_)
    ));
}

#[test]
fn sqlite_policy_store_survives_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("policy.sqlite");
    let store = SQLitePolicyStore::new(&path).unwrap();
    store.grant("user", BTreeSet::from([capability().key()]));
    assert!(store.capabilities("user").contains(&capability().key()));
    drop(store);
    let store = SQLitePolicyStore::new(&path).unwrap();
    assert!(store.capabilities("user").contains(&capability().key()));
}

#[test]
fn tool_release_payload_matches_python_fixture() {
    let fixture: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../tests/fixtures/parity/tool_release.json"
        ))
        .unwrap(),
    )
    .unwrap();
    let tool = &fixture["tool"];
    let source = fixture["source"].as_str().unwrap();
    let mut digest = Sha256::new();
    digest.update(source);
    let digest = format!("{:x}", digest.finalize());
    assert_eq!(digest, tool["source_digest"].as_str().unwrap());

    let capabilities = BTreeSet::from([Capability::new(
        tool["capabilities"][0]["name"].as_str().unwrap(),
        tool["capabilities"][0]["resource"].as_str().unwrap(),
        Operation::Execute,
    )
    .unwrap()]);
    let descriptor = ToolDescriptor::new(
        tool["tool_id"].as_str().unwrap(),
        tool["version"].as_str().unwrap(),
        kogwistar_agent::admission::ToolTrust::Core,
        &digest,
        capabilities,
    )
    .unwrap();
    let release = kogwistar_agent::admission::SignedToolRelease {
        descriptor,
        signature: String::new(),
    };
    let payload_hex = release
        .payload()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        payload_hex,
        fixture["expected_payload_hex"].as_str().unwrap()
    );

    let trust_key = fixture["trust_key_hex"]
        .as_str()
        .unwrap()
        .as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect::<Vec<u8>>();
    let verifier = kogwistar_agent::admission::ReleaseVerifier::new(&trust_key).unwrap();
    assert_eq!(
        verifier.sign_for_testing(&release),
        fixture["expected_signature"].as_str().unwrap()
    );
}

#[test]
fn image_and_artifact_release_payloads_match_python_fixture() {
    let fixture: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../tests/fixtures/parity/signed_releases.json"
        ))
        .unwrap(),
    )
    .unwrap();
    let trust_key = fixture["trust_key_hex"]
        .as_str()
        .unwrap()
        .as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect::<Vec<u8>>();
    let verifier = kogwistar_agent::admission::ReleaseVerifier::new(&trust_key).unwrap();

    let image_data = &fixture["image"];
    let image = kogwistar_agent::admission::SignedImageRelease::new(
        image_data["image"].as_str().unwrap(),
        image_data["expected_signature"].as_str().unwrap(),
        image_data["tool_id"].as_str().unwrap(),
    )
    .unwrap();
    let image_payload_hex = image
        .payload()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        image_payload_hex,
        image_data["expected_payload_hex"].as_str().unwrap()
    );
    assert!(verifier.verify_image(&image));

    let artifact_data = &fixture["artifact"];
    let capabilities = BTreeSet::from([Capability::new(
        artifact_data["capabilities"][0]["name"].as_str().unwrap(),
        artifact_data["capabilities"][0]["resource"]
            .as_str()
            .unwrap(),
        Operation::Execute,
    )
    .unwrap()]);
    let artifact = kogwistar_agent::admission::ArtifactManifest::new(
        kogwistar_agent::admission::ArtifactKind::Oci,
        artifact_data["artifact_id"].as_str().unwrap(),
        artifact_data["version"].as_str().unwrap(),
        artifact_data["digest"].as_str().unwrap(),
        artifact_data["tool_id"].as_str().unwrap(),
        capabilities,
        artifact_data["signer_id"].as_str().unwrap(),
        artifact_data["expected_signature"].as_str().unwrap(),
    )
    .unwrap();
    let artifact_payload_hex = artifact
        .payload()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        artifact_payload_hex,
        artifact_data["expected_payload_hex"].as_str().unwrap()
    );
    assert!(verifier.verify_artifact(&artifact));
}

#[test]
fn credential_store_reads_python_reference_record() {
    let fixture: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../tests/fixtures/parity/credential_record.json"
        ))
        .unwrap(),
    )
    .unwrap();
    let record_data = &fixture["record"];
    let path = tempfile::tempdir()
        .unwrap()
        .path()
        .join("shared-credentials.sqlite");
    let store = SQLiteCredentialStore::new(&path).unwrap();
    store
        .put(
            fixture["token"].as_str().unwrap(),
            kogwistar_agent::credentials::CredentialRecord {
                credential_id: record_data["credential_id"].as_str().unwrap().to_owned(),
                principal_id: record_data["principal_id"].as_str().unwrap().to_owned(),
                principal_kind: PrincipalKind::Tool,
                delegation_id: record_data["delegation_id"].as_str().unwrap().to_owned(),
                capabilities: BTreeSet::from([Capability::new(
                    record_data["capabilities"][0][0].as_str().unwrap(),
                    record_data["capabilities"][0][1].as_str().unwrap(),
                    Operation::Execute,
                )
                .unwrap()
                .key()]),
                expires_at: chrono::DateTime::parse_from_rfc3339(
                    record_data["expires_at"].as_str().unwrap(),
                )
                .unwrap()
                .with_timezone(&Utc),
            },
        )
        .unwrap();

    let record = store.get(fixture["token"].as_str().unwrap()).unwrap();
    assert_eq!(record.credential_id, "credential-1");
    assert_eq!(record.principal_id, "tool:reader");
    assert_eq!(record.principal_kind, PrincipalKind::Tool);
    assert_eq!(record.delegation_id, "delegation-1");
    assert!(record.capabilities.contains(
        &Capability::new("tool.run", "tool:reader", Operation::Execute)
            .unwrap()
            .key()
    ));
    assert!(!store.is_revoked("credential-1"));
    store.revoke("credential-1").unwrap();
    assert!(store.is_revoked("credential-1"));
}

#[test]
fn docker_command_matches_python_fixture() {
    let fixture: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../tests/fixtures/parity/docker_execution.json"
        ))
        .unwrap(),
    )
    .unwrap();
    let request_data = &fixture["request"];
    let environment = request_data["environment"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, value)| {
            (
                key.clone(),
                value.as_str().expect("string environment").to_owned(),
            )
        })
        .collect::<BTreeMap<String, String>>();
    let request = ExternalExecutionRequest::new(
        request_data["tool_id"].as_str().unwrap(),
        request_data["image"].as_str().unwrap(),
        request_data["argv"]
            .as_array()
            .unwrap()
            .iter()
            .map(serde_json::Value::as_str)
            .map(Option::unwrap)
            .map(str::to_owned)
            .collect(),
        environment,
        None,
        Some(request_data["execution_id"].as_str().unwrap().to_owned()),
    )
    .unwrap();
    let policy_data = &fixture["policy"];
    let policy = DockerPolicy {
        timeout_seconds: policy_data["timeout_seconds"].as_f64().unwrap(),
        memory: policy_data["memory"].as_str().unwrap().to_owned(),
        cpus: policy_data["cpus"].as_str().unwrap().to_owned(),
        pids_limit: policy_data["pids_limit"].as_u64().unwrap() as u32,
        user: policy_data["user"].as_str().unwrap().to_owned(),
        max_output_bytes: policy_data["max_output_bytes"].as_u64().unwrap() as usize,
        max_input_bytes: policy_data["max_input_bytes"].as_u64().unwrap() as usize,
    };
    let docker_environment = fixture["docker_environment"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, value)| {
            (
                key.clone(),
                value.as_str().expect("string docker env").to_owned(),
            )
        })
        .collect::<BTreeMap<String, String>>();
    let executor = DockerExecutor::new(
        policy,
        fixture["docker_command"].as_str().unwrap(),
        Some(docker_environment),
        None,
        false,
    )
    .unwrap();
    let command = executor.command(&request).unwrap();

    let expected_command = fixture["expected_command"]
        .as_array()
        .unwrap()
        .iter()
        .map(serde_json::Value::as_str)
        .map(Option::unwrap)
        .map(str::to_owned)
        .collect::<Vec<String>>();
    assert_eq!(command, expected_command);
}

#[test]
fn sqlite_policy_revision_and_revocation_survive_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("policy.sqlite");
    let broker = PolicyBroker::new(
        "initial",
        4,
        Arc::new(SQLitePolicyStore::new(&path).unwrap()),
    )
    .unwrap();
    broker.grant(&principal("agent:durable"), &[capability()]);
    assert_eq!(broker.policy_revision(), "initial:1");
    drop(broker);

    let broker = PolicyBroker::new(
        "initial",
        4,
        Arc::new(SQLitePolicyStore::new(&path).unwrap()),
    )
    .unwrap();
    broker.revoke_principal("agent:durable");
    assert_eq!(broker.policy_revision(), "initial:2");
    drop(broker);

    let broker = PolicyBroker::new(
        "initial",
        4,
        Arc::new(SQLitePolicyStore::new(&path).unwrap()),
    )
    .unwrap();
    let decision = broker.authorize(AuthorizationRequest {
        principal: principal("agent:durable"),
        capability: capability(),
        delegation: None,
        request_id: "request".to_owned(),
    });
    assert!(!decision.allowed);
    assert_eq!(decision.reason, "principal is revoked");
}

#[test]
fn sqlite_policy_store_rejects_unknown_schema_version() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("policy.sqlite");
    {
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE kogwistar_agent_schema (store_name TEXT PRIMARY KEY, schema_version INTEGER NOT NULL);
                   INSERT INTO kogwistar_agent_schema VALUES ('policy', 99);"#,
            )
            .unwrap();
    }
    let Err(error) = SQLitePolicyStore::new(&path) else {
        panic!("store accepted unsupported policy schema version");
    };
    assert!(error
        .to_string()
        .contains("unsupported policy schema version 99"));
}

#[test]
fn sqlite_credential_store_survives_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("credentials.sqlite");
    let store = SQLiteCredentialStore::new(&path).unwrap();
    let record = kogwistar_agent::credentials::CredentialRecord {
        credential_id: "credential".to_owned(),
        principal_id: "agent".to_owned(),
        principal_kind: PrincipalKind::Agent,
        delegation_id: "delegation".to_owned(),
        capabilities: BTreeSet::from([capability().key()]),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(1),
    };
    store.put("token", record.clone()).unwrap();
    drop(store);
    let store = SQLiteCredentialStore::new(&path).unwrap();
    assert_eq!(store.get("token"), Some(record));
}

#[test]
fn sqlite_credential_store_rejects_unknown_schema_version() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("credentials.sqlite");
    {
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE kogwistar_agent_schema (store_name TEXT PRIMARY KEY, schema_version INTEGER NOT NULL);
                   INSERT INTO kogwistar_agent_schema VALUES ('credentials', 99);"#,
            )
            .unwrap();
    }
    let Err(error) = SQLiteCredentialStore::new(&path) else {
        panic!("store accepted unsupported credentials schema version");
    };
    assert!(error
        .to_string()
        .contains("unsupported credentials schema version 99"));
}

#[cfg(unix)]
#[test]
fn sqlite_security_stores_restrict_files_on_posix() {
    use std::os::unix::fs::PermissionsExt;

    let directory = tempfile::tempdir().unwrap();
    let policy_path = directory.path().join("policy.sqlite");
    let credential_path = directory.path().join("credentials.sqlite");
    let audit_path = directory.path().join("audit.sqlite");
    SQLitePolicyStore::new(&policy_path).unwrap();
    SQLiteCredentialStore::new(&credential_path).unwrap();
    SQLiteAuditSink::new(&audit_path).unwrap();

    assert_eq!(
        policy_path.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        credential_path.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        audit_path.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
}

struct PermissiveAuthority;

impl kogwistar_agent::credentials::DelegationAuthority for PermissiveAuthority {
    fn validate_delegation(&self, _delegation: &kogwistar_agent::security::Delegation) -> bool {
        true
    }

    fn validate_credential_scope(
        &self,
        _delegation_id: &str,
        _principal: &Principal,
        _capabilities: BTreeSet<Capability>,
    ) -> bool {
        true
    }
}

#[test]
fn credential_revoke_and_environment_follow_python_reference() {
    let issuer = kogwistar_agent::credentials::CredentialIssuer::new(
        std::time::Duration::from_secs(60),
        Arc::new(kogwistar_agent::credentials::MemoryCredentialStore::new()),
        Some(Arc::new(PermissiveAuthority)),
    )
    .unwrap();
    let capability = Capability::new("tool.execute", "tool:tool", Operation::Execute).unwrap();
    let principal = Principal::new("tool:tool", PrincipalKind::Tool).unwrap();
    let delegation = kogwistar_agent::security::Delegation::new(
        "delegation",
        Principal::new("agent", PrincipalKind::Agent).unwrap(),
        principal.clone(),
        BTreeSet::from([capability.clone()]),
        None,
        None,
        1,
    )
    .unwrap();
    let credential = issuer
        .issue(principal, delegation, BTreeSet::from([capability]), None)
        .unwrap();
    assert!(issuer.validate(
        &credential.token,
        &credential.principal,
        &Capability::new("tool.execute", "tool:tool", Operation::Execute).unwrap(),
    ));
    issuer.revoke(&credential).unwrap();
    assert!(!issuer.validate(
        &credential.token,
        &credential.principal,
        &Capability::new("tool.execute", "tool:tool", Operation::Execute).unwrap(),
    ));

    let (variable, token) = credential.environment(" token ").unwrap();
    assert_eq!(variable, "token");
    assert_eq!(token, credential.token);
}

#[test]
fn policy_broker_validates_delegation_and_credential_scope() {
    use kogwistar_agent::credentials::DelegationAuthority;

    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
    let parent = Principal::new("agent:main", PrincipalKind::Agent).unwrap();
    let child = Principal::new("tool:tool", PrincipalKind::Tool).unwrap();
    let capability = Capability::new("tool.execute", "tool:tool", Operation::Execute).unwrap();
    broker.grant(&parent, std::slice::from_ref(&capability));
    let delegation = broker
        .create_delegation(
            parent,
            child.clone(),
            BTreeSet::from([capability.clone()]),
            None,
            None,
        )
        .unwrap();
    assert!(broker.validate_delegation(&delegation));
    assert!(broker.validate_credential_scope(
        &delegation.delegation_id,
        &child,
        BTreeSet::from([capability.clone()]),
    ));

    let expanded =
        BTreeSet::from([Capability::new("tool.write", "tool:tool", Operation::Write).unwrap()]);
    assert!(!broker.validate_credential_scope(&delegation.delegation_id, &child, expanded,));
    broker.revoke_delegation(&delegation);
    assert!(!broker.validate_delegation(&delegation));
}

#[test]
fn sqlite_audit_sink_maintains_hash_chain() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("audit.sqlite");
    let sink = SQLiteAuditSink::new(&path).unwrap();
    let decision = AuthorizationDecision {
        request_id: "request".to_owned(),
        allowed: true,
        reason: "ok".to_owned(),
        policy_revision: "initial".to_owned(),
    };
    let capability = capability();
    let event = ProvenanceEvent {
        event_id: "event".to_owned(),
        principal: principal("user"),
        capability: capability.clone(),
        operation: Operation::Read,
        resource: "graph".to_owned(),
        delegation_id: None,
        decision: decision.clone(),
        parent_principal_id: None,
        executor_id: Some("test".to_owned()),
        phase: EventPhase::Authorization,
        outcome: EventOutcome::Allowed,
        result_digest: None,
        occurred_at: chrono::Utc::now(),
        credential_id: None,
        initiator_principal_id: None,
        run_id: None,
    };
    sink.append(event).unwrap();
    assert!(sink.verify(None).unwrap());
}

fn audit_event(event_id: &str) -> ProvenanceEvent {
    let decision = AuthorizationDecision {
        request_id: event_id.to_owned(),
        allowed: true,
        reason: "ok".to_owned(),
        policy_revision: "initial".to_owned(),
    };
    ProvenanceEvent {
        event_id: event_id.to_owned(),
        principal: principal("user"),
        capability: capability(),
        operation: Operation::Read,
        resource: "graph".to_owned(),
        delegation_id: None,
        decision,
        parent_principal_id: None,
        executor_id: Some("test".to_owned()),
        phase: EventPhase::Authorization,
        outcome: EventOutcome::Allowed,
        result_digest: None,
        occurred_at: chrono::Utc::now(),
        credential_id: None,
        initiator_principal_id: None,
        run_id: None,
    }
}

#[test]
fn sqlite_audit_outbox_exports_and_acknowledges_idempotently() {
    let directory = tempfile::tempdir().unwrap();
    let sink = SQLiteAuditSink::new(directory.path().join("audit.sqlite")).unwrap();
    sink.append(audit_event("event-1")).unwrap();
    sink.append(audit_event("event-2")).unwrap();

    let first = sink.export_outbox(None, 1).unwrap();
    assert_eq!(first.items.len(), 1);
    assert_eq!(first.items[0].event_id, "event-1");
    assert_eq!(first.next_cursor.after_sequence, 1);
    let second = sink
        .export_outbox(
            Some(AuditOutboxCursor {
                after_sequence: first.next_cursor.after_sequence,
            }),
            10,
        )
        .unwrap();
    assert_eq!(second.items.len(), 1);
    assert_eq!(second.items[0].event_id, "event-2");

    let item = second.items[0].clone();
    assert!(sink.acknowledge_outbox(item.clone()).unwrap());
    assert!(sink.acknowledge_outbox(item).unwrap());
    let remaining = sink
        .export_outbox(Some(AuditOutboxCursor { after_sequence: 0 }), 10)
        .unwrap();
    assert_eq!(remaining.items.len(), 1);
    assert_eq!(remaining.items[0].event_id, "event-1");
}

#[test]
fn sqlite_audit_sink_rejects_unknown_schema_version() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("audit.sqlite");
    {
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE kogwistar_agent_schema (store_name TEXT PRIMARY KEY, schema_version INTEGER NOT NULL);
                   INSERT INTO kogwistar_agent_schema VALUES ('audit', 3);"#,
            )
            .unwrap();
    }
    let Err(error) = SQLiteAuditSink::new(&path) else {
        panic!("sink accepted unsupported audit schema version");
    };
    assert!(error
        .to_string()
        .contains("unsupported audit schema version 3"));
}

#[test]
fn sqlite_audit_sink_migrates_v1_and_backfills_outbox() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("audit.sqlite");
    {
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE kogwistar_agent_schema (store_name TEXT PRIMARY KEY, schema_version INTEGER NOT NULL);
                   INSERT INTO kogwistar_agent_schema VALUES ('audit', 1);
                   CREATE TABLE audit_events (
                       sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                       event_id TEXT NOT NULL,
                       event_json TEXT NOT NULL,
                       event_digest TEXT NOT NULL,
                       previous_digest TEXT NOT NULL
                   );
                   INSERT INTO audit_events
                       (event_id, event_json, event_digest, previous_digest)
                   VALUES ('event-1', '{}', 'invalid', 'not-zero');"#,
            )
            .unwrap();
    }
    let sink = SQLiteAuditSink::new(&path).unwrap();
    let batch = sink.export_outbox(None, 10).unwrap();
    assert_eq!(batch.items.len(), 1);
    assert_eq!(batch.items[0].event_id, "event-1");
    assert!(!sink.verify(None).unwrap());
}

#[test]
fn sqlite_audit_sink_serializes_independent_handles() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("audit.sqlite");
    let left = Arc::new(SQLiteAuditSink::new(&path).unwrap());
    let right = Arc::new(SQLiteAuditSink::new(&path).unwrap());
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for index in 0..10 {
                left.append(audit_event(&format!("left-{index}"))).unwrap();
            }
        });
        scope.spawn(|| {
            for index in 0..10 {
                right
                    .append(audit_event(&format!("right-{index}")))
                    .unwrap();
            }
        });
    });
    assert!(left.verify(None).unwrap());
    assert_eq!(left.head_digest().unwrap(), right.head_digest().unwrap());
}

#[test]
fn runtime_call_authorizes_and_audits_trusted_tool() {
    let _directory = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryPolicyStore::new());
    let broker = PolicyBroker::new("initial", 4, store.clone()).unwrap();
    let registry = Arc::new(kogwistar_agent::admission::TrustedToolRegistry::new());
    let descriptor = ToolDescriptor::new(
        "tool",
        "1.0",
        kogwistar_agent::admission::ToolTrust::Core,
        kogwistar_agent::admission::TrustedToolRegistry::digest_source(b"source").as_str(),
        BTreeSet::from([Capability::new("tool.execute", "tool:tool", Operation::Execute).unwrap()]),
    )
    .unwrap();
    registry
        .register_builtin(
            descriptor,
            Arc::new(TestTool),
            kogwistar_agent::admission::TrustedToolRegistry::digest_source(b"source").as_str(),
            b"source",
        )
        .unwrap();
    broker.grant(
        &principal("agent"),
        &[Capability::new("tool.execute", "tool:tool", Operation::Execute).unwrap()],
    );
    let runtime = AgentRuntime {
        principal: principal("agent"),
        policy: broker,
        tools: registry,
        audit: Arc::new(kogwistar_agent::audit::InMemoryAuditSink::new()),
        observability: Arc::new(kogwistar_agent::observability::NoopObservabilitySink),
        credentials: None,
        initiator: None,
        require_external_delegation: false,
    };
    let result = runtime
        .call(
            "tool",
            serde_json::json!({"value": 1}),
            "tool.execute",
            "tool:tool",
            Operation::Execute,
        )
        .unwrap();
    assert!(result.error.is_none());
    assert!(matches!(
        result.value,
        Some(kogwistar_agent::runtime::ExecutionResultValue::Trusted(_))
    ));
}

#[test]
fn docker_executor_pins_image_and_hardens_command() {
    let request = ExternalExecutionRequest::new(
        "tool",
        "registry.example/app@sha256:0000000000000000000000000000000000000000000000000000000000000000",
        vec!["--flag".to_owned()],
        BTreeMap::new(),
        None,
        Some("execution".to_owned()),
    )
    .unwrap();
    let executor =
        DockerExecutor::new(DockerPolicy::default(), "docker", None, None, false).unwrap();
    let command = executor.command(&request).unwrap();
    assert!(command.contains(&"--network".to_owned()));
    assert!(command.contains(&"none".to_owned()));
    assert!(command.contains(&"--read-only".to_owned()));
    assert!(command.contains(&"--cap-drop".to_owned()));
}

#[test]
fn mcp_gateway_requires_delegated_tool_principal() {
    let runtime = AgentRuntime {
        principal: principal("agent"),
        policy: PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap(),
        tools: Arc::new(kogwistar_agent::admission::TrustedToolRegistry::new()),
        audit: Arc::new(kogwistar_agent::audit::InMemoryAuditSink::new()),
        observability: Arc::new(kogwistar_agent::observability::NoopObservabilitySink),
        credentials: None,
        initiator: None,
        require_external_delegation: false,
    };
    let server = McpServerDescriptor::new(
        "server",
        "registry.example/server@sha256:0000000000000000000000000000000000000000000000000000000000000000",
        vec!["--run".to_owned()],
    )
    .unwrap();
    let invocation =
        McpInvocation::new("tool", serde_json::json!({}), Some("request".to_owned())).unwrap();
    let executor =
        DockerExecutor::new(DockerPolicy::default(), "docker", None, None, false).unwrap();
    runtime.policy.grant(
        &principal("agent"),
        &[Capability::new("mcp.invoke", "mcp:server", Operation::Execute).unwrap()],
    );
    let delegation = runtime
        .policy
        .create_delegation(
            principal("agent"),
            tool_principal("server"),
            BTreeSet::from([
                Capability::new("mcp.invoke", "mcp:server", Operation::Execute).unwrap(),
            ]),
            None,
            Some(chrono::Utc::now() + chrono::Duration::minutes(1)),
        )
        .unwrap();
    let credential = kogwistar_agent::credentials::ScopedCredential {
        credential_id: "credential".to_owned(),
        principal: principal("other"),
        delegation_id: delegation.delegation_id.clone(),
        capabilities: BTreeSet::from([Capability::new(
            "mcp.invoke",
            "mcp:server",
            Operation::Execute,
        )
        .unwrap()]),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(1),
        token: "token".to_owned(),
    };
    let result = McpGateway::invoke(
        &runtime,
        &server,
        &invocation,
        &executor,
        &delegation,
        &credential,
    );
    assert!(matches!(
        result,
        Err(kogwistar_agent::AgentError::Denied(_))
    ));
}
