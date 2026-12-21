//! Fail-closed authorization and provenance contracts.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PrincipalKind {
    User,
    Agent,
    Tool,
    Service,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Read,
    Write,
    Execute,
    Delegate,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventPhase {
    Authorization,
    Completion,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventOutcome {
    Allowed,
    Denied,
    Succeeded,
    Failed,
    TimedOut,
    Cancelled,
}

pub fn required(value: &str, field_name: &str) -> Result<String, crate::AgentError> {
    if value.is_empty() {
        return Err(crate::AgentError::InvalidRequest(format!(
            "{field_name} is required"
        )));
    }
    if value != value.trim() {
        return Err(crate::AgentError::InvalidRequest(format!(
            "{field_name} must not have surrounding whitespace"
        )));
    }
    if value
        .chars()
        .any(|character| (character as u32) < 32 || (character as u32) == 127)
    {
        return Err(crate::AgentError::InvalidRequest(format!(
            "{field_name} must not contain control characters"
        )));
    }
    Ok(value.to_owned())
}

pub fn is_pinned_image(image: &str) -> bool {
    let Some((prefix, digest)) = image.rsplit_once("@sha256:") else {
        return false;
    };
    !prefix.is_empty()
        && digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Principal {
    pub principal_id: String,
    pub kind: PrincipalKind,
}

impl Principal {
    pub fn new(principal_id: &str, kind: PrincipalKind) -> Result<Self, crate::AgentError> {
        Ok(Self {
            principal_id: required(principal_id, "principal_id")?,
            kind,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Capability {
    pub name: String,
    pub resource: String,
    pub operation: Operation,
}

impl Capability {
    pub fn new(
        name: &str,
        resource: &str,
        operation: Operation,
    ) -> Result<Self, crate::AgentError> {
        Ok(Self {
            name: required(name, "name")?,
            resource: required(resource, "resource")?,
            operation,
        })
    }

    pub fn key(&self) -> CapabilityKey {
        CapabilityKey {
            name: self.name.clone(),
            resource: self.resource.clone(),
            operation: self.operation,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct CapabilityKey {
    pub name: String,
    pub resource: String,
    pub operation: Operation,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Delegation {
    pub delegation_id: String,
    pub delegator: Principal,
    pub delegate: Principal,
    pub capabilities: std::collections::BTreeSet<Capability>,
    pub parent_delegation_id: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
    pub depth: u32,
}

impl Delegation {
    pub fn new(
        delegation_id: &str,
        delegator: Principal,
        delegate: Principal,
        capabilities: std::collections::BTreeSet<Capability>,
        parent_delegation_id: Option<String>,
        expires_at: Option<DateTime<Utc>>,
        depth: u32,
    ) -> Result<Self, crate::AgentError> {
        let delegation_id = required(delegation_id, "delegation_id")?;
        if delegator == delegate {
            return Err(crate::AgentError::InvalidRequest(
                "delegator and delegate must differ".to_owned(),
            ));
        }
        if depth < 1 {
            return Err(crate::AgentError::InvalidRequest(
                "delegation depth must be positive".to_owned(),
            ));
        }
        Ok(Self {
            delegation_id,
            delegator,
            delegate,
            capabilities,
            parent_delegation_id,
            expires_at,
            depth,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AuthorizationRequest {
    pub principal: Principal,
    pub capability: Capability,
    pub delegation: Option<Delegation>,
    pub request_id: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AuthorizationDecision {
    pub request_id: String,
    pub allowed: bool,
    pub reason: String,
    pub policy_revision: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProvenanceEvent {
    pub event_id: String,
    pub principal: Principal,
    pub capability: Capability,
    pub operation: Operation,
    pub resource: String,
    pub delegation_id: Option<String>,
    pub decision: AuthorizationDecision,
    pub parent_principal_id: Option<String>,
    pub executor_id: Option<String>,
    pub phase: EventPhase,
    pub outcome: EventOutcome,
    pub result_digest: Option<String>,
    pub occurred_at: DateTime<Utc>,
    pub credential_id: Option<String>,
    pub initiator_principal_id: Option<String>,
    #[serde(default)]
    pub run_id: Option<String>,
}

impl ProvenanceEvent {
    pub fn digest(&self) -> String {
        let material = [
            self.event_id.as_str(),
            self.principal.principal_id.as_str(),
            self.capability.name.as_str(),
            serde_plain(self.operation).as_str(),
            self.resource.as_str(),
            self.delegation_id.as_deref().unwrap_or(""),
            self.credential_id.as_deref().unwrap_or(""),
            self.initiator_principal_id.as_deref().unwrap_or(""),
            self.decision.request_id.as_str(),
            if self.decision.allowed {
                "True"
            } else {
                "False"
            },
            self.parent_principal_id.as_deref().unwrap_or(""),
            self.executor_id.as_deref().unwrap_or(""),
            serde_plain(self.phase).as_str(),
            serde_plain(self.outcome).as_str(),
            self.result_digest.as_deref().unwrap_or(""),
            self.run_id.as_deref().unwrap_or(""),
        ]
        .join("|");
        let mut digest = Sha256::new();
        digest.update(material.as_bytes());
        format!("{:x}", digest.finalize())
    }
}

fn serde_plain<T: std::fmt::Debug>(value: T) -> String {
    let text = format!("{value:?}");
    text.chars()
        .map(|character| {
            if character.is_uppercase() {
                character.to_ascii_lowercase()
            } else {
                character
            }
        })
        .map(|character| if character == '_' { '_' } else { character })
        .collect()
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct UntrustedOutput {
    pub source_principal: Principal,
    pub content: String,
    pub execution_id: String,
    pub provenance_event_id: String,
}

impl UntrustedOutput {
    pub fn new(
        source_principal: Principal,
        content: String,
        execution_id: &str,
        provenance_event_id: &str,
    ) -> Result<Self, crate::AgentError> {
        Ok(Self {
            source_principal,
            content,
            execution_id: required(execution_id, "execution_id")?,
            provenance_event_id: required(provenance_event_id, "provenance_event_id")?,
        })
    }
}

impl UntrustedOutput {
    pub fn content_digest(&self) -> String {
        let mut digest = Sha256::new();
        digest.update(self.content.as_bytes());
        format!("{:x}", digest.finalize())
    }

    pub fn context_record(&self) -> serde_json::Value {
        serde_json::json!({
            "trust": "untrusted",
            "source_principal": self.source_principal.principal_id,
            "execution_id": self.execution_id,
            "provenance_event_id": self.provenance_event_id,
            "content_digest": self.content_digest(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provenance_digest_is_stable() {
        let principal = Principal::new("user", PrincipalKind::User).unwrap();
        let capability = Capability::new("graph.read", "graph", Operation::Read).unwrap();
        let decision = AuthorizationDecision {
            request_id: "req".to_owned(),
            allowed: true,
            reason: "ok".to_owned(),
            policy_revision: "initial".to_owned(),
        };
        let event = ProvenanceEvent {
            event_id: "event".to_owned(),
            principal: principal.clone(),
            capability: capability.clone(),
            operation: Operation::Read,
            resource: "graph".to_owned(),
            delegation_id: None,
            decision: decision.clone(),
            parent_principal_id: None,
            executor_id: None,
            phase: EventPhase::Authorization,
            outcome: EventOutcome::Allowed,
            result_digest: None,
            occurred_at: DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            credential_id: None,
            initiator_principal_id: None,
            run_id: None,
        };
        assert_eq!(event.digest(), event.digest());
    }
}
