//! Explicit, language-agnostic plugin seams.
//!
//! A seam is a JSON-shaped contract that a plugin written in another
//! language can satisfy without linking against the typed Rust contracts.
//! The pure Rust path uses the typed contracts in `orchestration`,
//! `execution`, and `credentials` directly. The interoperability path adapts
//! a seam implementation into those typed contracts with the adapters in
//! this module, so both paths can drive the same governed runtime.

use std::sync::Arc;

use serde_json::Value;

use crate::credentials::CredentialRecord;

/// A model provider implemented behind a language-agnostic boundary.
pub trait ModelProvider: Send + Sync {
    fn complete(&self, request: Value) -> Result<Value, crate::AgentError>;

    /// Report whether this provider implements the steer seam.
    fn accepts_control(&self) -> bool {
        false
    }

    /// Complete one turn with an optional steer delivered at the seam.
    fn complete_with_control(
        &self,
        request: Value,
        _control: Option<Value>,
    ) -> Result<Value, crate::AgentError> {
        self.complete(request)
    }
}

/// An external executor implemented behind a language-agnostic boundary.
pub trait ExternalExecutor: Send + Sync {
    fn run(&self, request: Value) -> Result<Value, crate::AgentError>;
}

/// A credential store implemented behind a language-agnostic boundary.
pub trait CredentialStore: Send + Sync {
    fn put(&self, token_digest: &str, record: Value) -> Result<(), crate::AgentError>;
    fn get(&self, token_digest: &str) -> Result<Option<Value>, crate::AgentError>;
    fn revoke(&self, credential_id: &str) -> Result<(), crate::AgentError>;
    fn is_revoked(&self, credential_id: &str) -> Result<bool, crate::AgentError>;
}

/// Adapt a language-agnostic provider into the typed orchestrator contract.
pub struct SeamModelProvider {
    provider: Arc<dyn ModelProvider>,
}

impl SeamModelProvider {
    pub fn new(provider: Arc<dyn ModelProvider>) -> Self {
        Self { provider }
    }
}

impl crate::orchestration::ModelProvider for SeamModelProvider {
    fn complete(
        &self,
        request: crate::orchestration::ModelRequest,
    ) -> Result<crate::orchestration::ModelResponse, crate::AgentError> {
        let payload = serde_json::to_value(&request)?;
        let response = self.provider.complete(payload)?;
        Ok(serde_json::from_value(response)?)
    }

    fn accepts_control(&self) -> bool {
        self.provider.accepts_control()
    }

    fn complete_with_control(
        &self,
        request: crate::orchestration::ModelRequest,
        control: Option<&crate::control::ControlItem>,
    ) -> Result<crate::orchestration::ModelResponse, crate::AgentError> {
        let payload = serde_json::to_value(&request)?;
        let control_payload = match control {
            Some(item) => Some(serde_json::to_value(item)?),
            None => None,
        };
        let response = self
            .provider
            .complete_with_control(payload, control_payload)?;
        Ok(serde_json::from_value(response)?)
    }
}

/// Adapt a language-agnostic executor into the typed execution contract.
pub struct SeamExternalExecutor {
    executor: Arc<dyn ExternalExecutor>,
}

impl SeamExternalExecutor {
    pub fn new(executor: Arc<dyn ExternalExecutor>) -> Self {
        Self { executor }
    }
}

impl crate::execution::ExternalExecutor for SeamExternalExecutor {
    fn run(
        &self,
        request: crate::execution::ExternalExecutionRequest,
    ) -> Result<crate::execution::ExternalExecutionResult, crate::AgentError> {
        let payload = serde_json::to_value(&request)?;
        let response = self.executor.run(payload)?;
        Ok(serde_json::from_value(response)?)
    }
}

/// Adapt a language-agnostic credential store into the typed contract.
pub struct SeamCredentialStore {
    store: Arc<dyn CredentialStore>,
}

impl SeamCredentialStore {
    pub fn new(store: Arc<dyn CredentialStore>) -> Self {
        Self { store }
    }
}

impl crate::credentials::CredentialStore for SeamCredentialStore {
    fn put(&self, token_digest: &str, record: CredentialRecord) -> Result<(), crate::AgentError> {
        let payload = serde_json::to_value(&record)?;
        self.store.put(token_digest, payload)
    }

    fn get(&self, token_digest: &str) -> Option<CredentialRecord> {
        let payload = self.store.get(token_digest).ok()??;
        serde_json::from_value(payload).ok()
    }

    fn revoke(&self, credential_id: &str) -> Result<(), crate::AgentError> {
        self.store.revoke(credential_id)
    }

    fn is_revoked(&self, credential_id: &str) -> bool {
        self.store.is_revoked(credential_id).unwrap_or(true)
    }
}
