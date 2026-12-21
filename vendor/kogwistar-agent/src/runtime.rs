//! Bounded runtime boundary; it authorizes before any execution.

use crate::admission::TrustedToolRegistry;
use crate::audit::AuditSink;
use crate::cancellation::CancellationToken;
use crate::credentials::{CredentialIssuer, ScopedCredential};
use crate::execution::{ExternalExecutionRequest, ExternalExecutionResult, ExternalExecutor};
use crate::policy_store::PolicyBroker;
use crate::security::{
    AuthorizationDecision, AuthorizationRequest, Capability, Delegation, EventOutcome, EventPhase,
    Operation, Principal, ProvenanceEvent, UntrustedOutput,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

pub fn decide_runtime_retry_from_core(payload_json: &str) -> Result<String, crate::AgentError> {
    kogwistar_runtime::decide_runtime_retry_from_str(payload_json)
        .map_err(|error| crate::AgentError::InvalidRequest(error.to_string()))
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ExecutionResultValue {
    Trusted(serde_json::Value),
    External(ExternalExecutionResult),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ExecutionResult {
    pub request_id: String,
    pub tool_id: String,
    pub value: Option<ExecutionResultValue>,
    pub error: Option<String>,
    pub provenance: ProvenanceEvent,
    pub cancelled: bool,
}

#[derive(Clone)]
pub struct AgentRuntime {
    pub principal: Principal,
    pub policy: PolicyBroker,
    pub tools: Arc<TrustedToolRegistry>,
    pub audit: Arc<dyn AuditSink>,
    pub observability: Arc<dyn crate::observability::ObservabilitySink>,
    pub credentials: Option<Arc<CredentialIssuer>>,
    pub initiator: Option<Principal>,
    pub require_external_delegation: bool,
}

impl AgentRuntime {
    pub fn delegate_external(
        &self,
        delegate: &Principal,
        capabilities: std::collections::BTreeSet<Capability>,
        expires_at: Option<chrono::DateTime<chrono::Utc>>,
        parent_delegation: Option<&Delegation>,
    ) -> Result<(Delegation, ScopedCredential), crate::AgentError> {
        let Some(credentials) = self.credentials.as_ref() else {
            return Err(crate::AgentError::InvalidRequest(
                "a credential issuer is required for external delegation".to_owned(),
            ));
        };
        let delegation = self.policy.create_delegation(
            self.principal.clone(),
            delegate.clone(),
            capabilities.clone(),
            parent_delegation,
            expires_at,
        )?;
        let credential =
            credentials.issue(delegate.clone(), delegation.clone(), capabilities, None)?;
        Ok((delegation, credential))
    }

    pub fn call(
        &self,
        tool_id: &str,
        arguments: serde_json::Value,
        capability_name: &str,
        resource: &str,
        operation: Operation,
    ) -> Result<ExecutionResult, crate::AgentError> {
        self.call_with_control(
            tool_id,
            arguments,
            capability_name,
            resource,
            operation,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn call_with_control(
        &self,
        tool_id: &str,
        arguments: serde_json::Value,
        capability_name: &str,
        resource: &str,
        operation: Operation,
        cancel: Option<&CancellationToken>,
        run_id: Option<&str>,
    ) -> Result<ExecutionResult, crate::AgentError> {
        let (descriptor, implementation) = self.tools.get(tool_id)?;
        let capability = descriptor
            .capabilities
            .iter()
            .find(|capability| {
                capability.name == capability_name
                    && capability.resource == resource
                    && capability.operation == operation
            })
            .cloned()
            .ok_or_else(|| {
                crate::AgentError::Denied(
                    "tool does not declare the requested scoped capability".to_owned(),
                )
            })?;
        let request = AuthorizationRequest {
            principal: self.principal.clone(),
            capability: capability.clone(),
            delegation: None,
            request_id: Uuid::new_v4().to_string(),
        };
        let decision = self.policy.authorize(request.clone());
        let event = ProvenanceEvent {
            event_id: Uuid::new_v4().to_string(),
            principal: self.principal.clone(),
            capability: capability.clone(),
            operation,
            resource: resource.to_owned(),
            delegation_id: None,
            decision: decision.clone(),
            parent_principal_id: None,
            executor_id: Some(format!("trusted-in-process:{tool_id}")),
            phase: EventPhase::Authorization,
            outcome: if decision.allowed {
                EventOutcome::Allowed
            } else {
                EventOutcome::Denied
            },
            result_digest: None,
            occurred_at: chrono::Utc::now(),
            credential_id: None,
            initiator_principal_id: self
                .initiator
                .as_ref()
                .map(|principal| principal.principal_id.clone()),
            run_id: run_id.map(|value| value.to_owned()),
        };
        self.audit.append(event.clone())?;
        self.observability
            .record(crate::observability::ObservabilityEvent::new(
                "tool.authorization",
                run_id.map(|value| value.to_owned()),
                serde_json::json!({
                    "tool_id": tool_id,
                    "resource": resource,
                    "operation": operation,
                    "allowed": decision.allowed,
                    "reason": decision.reason,
                    "policy_revision": decision.policy_revision,
                }),
            )?)?;
        if !decision.allowed {
            return Ok(ExecutionResult {
                request_id: request.request_id,
                tool_id: tool_id.to_owned(),
                value: None,
                error: Some(decision.reason),
                provenance: event,
                cancelled: false,
            });
        }
        if cancel.is_some_and(|token| token.is_cancelled()) {
            self.audit
                .append(Self::completion(&event, EventOutcome::Cancelled, &[]))?;
            return Ok(ExecutionResult {
                request_id: request.request_id,
                tool_id: tool_id.to_owned(),
                value: None,
                error: Some("run cancelled".to_owned()),
                provenance: event,
                cancelled: true,
            });
        }
        let value = implementation.call(arguments);
        if cancel.is_some_and(|token| token.is_cancelled()) {
            let material = serde_json::to_vec(&value.as_ref().unwrap_or(&serde_json::Value::Null))
                .unwrap_or_default();
            self.audit
                .append(Self::completion(&event, EventOutcome::Cancelled, &material))?;
            return Ok(ExecutionResult {
                request_id: request.request_id,
                tool_id: tool_id.to_owned(),
                value: None,
                error: Some("run cancelled".to_owned()),
                provenance: event,
                cancelled: true,
            });
        }
        let outcome = match value {
            Ok(value) => {
                let material = serde_json::to_vec(&value).unwrap_or_default();
                self.audit
                    .append(Self::completion(&event, EventOutcome::Succeeded, &material))?;
                ExecutionResult {
                    request_id: request.request_id,
                    tool_id: tool_id.to_owned(),
                    value: Some(ExecutionResultValue::Trusted(value)),
                    error: None,
                    provenance: event,
                    cancelled: false,
                }
            }
            Err(error) => {
                self.audit.append(Self::completion(
                    &event,
                    EventOutcome::Failed,
                    serde_json::to_vec(&error.to_string())
                        .unwrap_or_default()
                        .as_slice(),
                ))?;
                ExecutionResult {
                    request_id: request.request_id,
                    tool_id: tool_id.to_owned(),
                    value: None,
                    error: Some(error.to_string()),
                    provenance: event,
                    cancelled: false,
                }
            }
        };
        Ok(outcome)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn call_external(
        &self,
        request: ExternalExecutionRequest,
        executor: &dyn ExternalExecutor,
        capability_name: &str,
        resource: &str,
        delegation: Option<&Delegation>,
        credential: Option<&ScopedCredential>,
        credential_variable: Option<&str>,
    ) -> Result<ExecutionResult, crate::AgentError> {
        self.call_external_with_control(
            request,
            executor,
            capability_name,
            resource,
            delegation,
            credential,
            credential_variable,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn call_external_with_control(
        &self,
        mut request: ExternalExecutionRequest,
        executor: &dyn ExternalExecutor,
        capability_name: &str,
        resource: &str,
        delegation: Option<&Delegation>,
        credential: Option<&ScopedCredential>,
        credential_variable: Option<&str>,
        cancel: Option<&CancellationToken>,
        run_id: Option<&str>,
    ) -> Result<ExecutionResult, crate::AgentError> {
        if self.require_external_delegation && delegation.is_none() {
            return Err(crate::AgentError::Denied(
                "external execution requires a delegated child principal".to_owned(),
            ));
        }
        let expected_resource = if capability_name == "mcp.invoke" {
            format!("mcp:{}", request.tool_id.trim())
        } else {
            format!("tool:{}", request.tool_id.trim())
        };
        if resource != expected_resource {
            return Err(crate::AgentError::Denied(
                "external resource does not match requested tool".to_owned(),
            ));
        }
        let capability = Capability::new(capability_name, resource, Operation::Execute)?;
        let mut execution_principal = self.principal.clone();
        if let Some(delegation) = delegation {
            let Some(credential) = credential else {
                return Err(crate::AgentError::Denied(
                    "delegated external execution requires scoped credential".to_owned(),
                ));
            };
            let Some(credentials) = self.credentials.as_ref() else {
                return Err(crate::AgentError::Denied(
                    "delegated external execution requires scoped credential".to_owned(),
                ));
            };
            if credential.delegation_id != delegation.delegation_id {
                return Err(crate::AgentError::Denied(
                    "scoped credential is bound to a different delegation".to_owned(),
                ));
            }
            execution_principal = credential.principal.clone();
            if !credentials.validate(&credential.token, &execution_principal, &capability) {
                return Err(crate::AgentError::Denied(
                    "scoped credential is invalid or expired".to_owned(),
                ));
            }
            if let Some(variable) = credential_variable {
                let (key, token) = credential.environment(variable)?;
                if request.environment.contains_key(&key) {
                    return Err(crate::AgentError::InvalidRequest(
                        "credential environment variable is already set".to_owned(),
                    ));
                }
                request.environment.insert(key, token);
            }
        } else if credential_variable.is_some() {
            return Err(crate::AgentError::Denied(
                "credential environment requires delegated execution".to_owned(),
            ));
        }
        let auth_request = AuthorizationRequest {
            principal: execution_principal.clone(),
            capability: capability.clone(),
            delegation: delegation.cloned(),
            request_id: Uuid::new_v4().to_string(),
        };
        let decision = self.policy.authorize(auth_request.clone());
        let event = ProvenanceEvent {
            event_id: Uuid::new_v4().to_string(),
            principal: execution_principal.clone(),
            capability,
            operation: Operation::Execute,
            resource: resource.to_owned(),
            delegation_id: delegation.map(|delegation| delegation.delegation_id.clone()),
            decision: decision.clone(),
            parent_principal_id: delegation.map(|_| self.principal.principal_id.clone()),
            executor_id: Some(format!("external:{}", request.tool_id)),
            phase: EventPhase::Authorization,
            outcome: if decision.allowed {
                EventOutcome::Allowed
            } else {
                EventOutcome::Denied
            },
            result_digest: None,
            occurred_at: chrono::Utc::now(),
            credential_id: credential.map(|credential| credential.credential_id.clone()),
            initiator_principal_id: self
                .initiator
                .as_ref()
                .map(|principal| principal.principal_id.clone()),
            run_id: run_id.map(|value| value.to_owned()),
        };
        self.audit.append(event.clone())?;
        if !decision.allowed {
            return Ok(ExecutionResult {
                request_id: auth_request.request_id,
                tool_id: request.tool_id,
                value: None,
                error: Some(decision.reason),
                provenance: event,
                cancelled: false,
            });
        }
        if cancel.is_some_and(|token| token.is_cancelled()) {
            self.audit
                .append(Self::completion(&event, EventOutcome::Cancelled, &[]))?;
            return Ok(ExecutionResult {
                request_id: auth_request.request_id,
                tool_id: request.tool_id,
                value: None,
                error: Some("run cancelled".to_owned()),
                provenance: event,
                cancelled: true,
            });
        }
        let (outcome, cancelled) = Self::run_cancellable(&request, executor, cancel);
        if cancelled {
            let mut material = Vec::new();
            if let Ok(result) = &outcome {
                material.extend_from_slice(&result.stdout);
                material.push(0);
                material.extend_from_slice(&result.stderr);
            }
            self.audit
                .append(Self::completion(&event, EventOutcome::Cancelled, &material))?;
            return Ok(ExecutionResult {
                request_id: auth_request.request_id,
                tool_id: request.tool_id,
                value: None,
                error: Some("external execution cancelled".to_owned()),
                provenance: event,
                cancelled: true,
            });
        }
        let outcome = outcome?;
        if outcome.cancelled {
            let mut material = outcome.stdout.clone();
            material.push(0);
            material.extend_from_slice(&outcome.stderr);
            self.audit
                .append(Self::completion(&event, EventOutcome::Cancelled, &material))?;
            return Ok(ExecutionResult {
                request_id: auth_request.request_id,
                tool_id: request.tool_id,
                value: None,
                error: Some("external execution cancelled".to_owned()),
                provenance: event,
                cancelled: true,
            });
        }
        let result = outcome;
        let outcome_kind = if result.returncode == Some(0) && !result.timed_out {
            EventOutcome::Succeeded
        } else if result.timed_out {
            EventOutcome::TimedOut
        } else {
            EventOutcome::Failed
        };
        let mut material = result.stdout.clone();
        material.push(0);
        material.extend_from_slice(&result.stderr);
        let completion = Self::completion(&event, outcome_kind, &material);
        let completion = ProvenanceEvent {
            result_digest: Some(format!("{:x}", Sha256::digest(material.as_slice()))),
            ..completion
        };
        self.audit.append(completion)?;
        let error = match outcome_kind {
            EventOutcome::Succeeded => None,
            EventOutcome::TimedOut => Some("external execution timed out".to_owned()),
            _ => Some(format!(
                "external exit code {}",
                result
                    .returncode
                    .map(|code| code.to_string())
                    .unwrap_or_default()
            )),
        };
        Ok(ExecutionResult {
            request_id: auth_request.request_id,
            tool_id: request.tool_id,
            value: Some(ExecutionResultValue::External(result)),
            error,
            provenance: event,
            cancelled: false,
        })
    }

    /// Record a refusal for an external execution that never reached the policy.
    ///
    /// The run-scoped admission boundary refuses a tool that the run did not
    /// declare. The refusal is written to the audit chain so the attempt is
    /// never invisible, and no executor is reached.
    pub fn deny_external(
        &self,
        tool_id: &str,
        resource: &str,
        reason: &str,
        run_id: Option<&str>,
    ) -> Result<ExecutionResult, crate::AgentError> {
        let capability = Capability::new("tool.run", resource, Operation::Execute)?;
        let request_id = Uuid::new_v4().to_string();
        let decision = AuthorizationDecision {
            request_id: request_id.clone(),
            allowed: false,
            reason: reason.to_owned(),
            policy_revision: self.policy.policy_revision(),
        };
        let event = ProvenanceEvent {
            event_id: Uuid::new_v4().to_string(),
            principal: self.principal.clone(),
            capability,
            operation: Operation::Execute,
            resource: resource.to_owned(),
            delegation_id: None,
            decision,
            parent_principal_id: None,
            executor_id: Some(format!("external:{tool_id}")),
            phase: EventPhase::Authorization,
            outcome: EventOutcome::Denied,
            result_digest: None,
            occurred_at: chrono::Utc::now(),
            credential_id: None,
            initiator_principal_id: self
                .initiator
                .as_ref()
                .map(|principal| principal.principal_id.clone()),
            run_id: run_id.map(|value| value.to_owned()),
        };
        self.audit.append(event.clone())?;
        Ok(ExecutionResult {
            request_id,
            tool_id: tool_id.to_owned(),
            value: None,
            error: Some(reason.to_owned()),
            provenance: event,
            cancelled: false,
        })
    }

    fn run_cancellable(
        request: &ExternalExecutionRequest,
        executor: &dyn ExternalExecutor,
        cancel: Option<&CancellationToken>,
    ) -> (Result<ExternalExecutionResult, crate::AgentError>, bool) {
        let Some(token) = cancel else {
            return (executor.run(request.clone()), false);
        };
        let (outcome, cancelled) = std::thread::scope(|scope| {
            let handle = scope.spawn(|| executor.run(request.clone()));
            let mut cancelled = false;
            loop {
                if handle.is_finished() {
                    break;
                }
                if token.is_cancelled() {
                    cancelled = true;
                    let _ = executor.cancel(&request.execution_id);
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            let outcome = match handle.join() {
                Ok(result) => result,
                Err(_) => Err(crate::AgentError::Transport(
                    "external executor panicked".to_owned(),
                )),
            };
            (outcome, cancelled)
        });
        (outcome, cancelled)
    }

    pub fn as_untrusted_output(
        result: &ExecutionResult,
        execution_id: &str,
    ) -> Result<UntrustedOutput, crate::AgentError> {
        let Some(ExecutionResultValue::External(output)) = result.value.as_ref() else {
            return Err(crate::AgentError::InvalidRequest(
                "execution result does not contain external output".to_owned(),
            ));
        };
        UntrustedOutput::new(
            result.provenance.principal.clone(),
            String::from_utf8_lossy(&output.stdout).to_string(),
            execution_id,
            &result.provenance.event_id,
        )
    }

    fn completion(
        event: &ProvenanceEvent,
        outcome: EventOutcome,
        material: &[u8],
    ) -> ProvenanceEvent {
        ProvenanceEvent {
            event_id: Uuid::new_v4().to_string(),
            principal: event.principal.clone(),
            capability: event.capability.clone(),
            operation: event.operation,
            resource: event.resource.clone(),
            delegation_id: event.delegation_id.clone(),
            decision: event.decision.clone(),
            parent_principal_id: event.parent_principal_id.clone(),
            executor_id: event.executor_id.clone(),
            phase: EventPhase::Completion,
            outcome,
            result_digest: Some(format!("{:x}", Sha256::digest(material))),
            occurred_at: chrono::Utc::now(),
            credential_id: event.credential_id.clone(),
            initiator_principal_id: event.initiator_principal_id.clone(),
            run_id: event.run_id.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admission::TrustedToolRegistry;
    use crate::audit::InMemoryAuditSink;
    use crate::policy_store::{MemoryPolicyStore, PolicyBroker};
    use crate::security::PrincipalKind;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn core_retry_decision_bridge_is_available() {
        let decision =
            decide_runtime_retry_from_core(r#"{"retry_budget":1,"attempt_number":1}"#).unwrap();
        assert!(decision.starts_with('{'));
    }

    struct BlockingExecutor {
        cancelled: AtomicBool,
        released: std::sync::Mutex<bool>,
        notified: std::sync::Condvar,
    }

    impl BlockingExecutor {
        fn new() -> Self {
            Self {
                cancelled: AtomicBool::new(false),
                released: std::sync::Mutex::new(false),
                notified: std::sync::Condvar::new(),
            }
        }
    }

    impl ExternalExecutor for BlockingExecutor {
        fn run(
            &self,
            _request: ExternalExecutionRequest,
        ) -> Result<ExternalExecutionResult, crate::AgentError> {
            let mut released = self.released.lock().unwrap();
            while !*released {
                released = self.notified.wait(released).unwrap();
            }
            Ok(ExternalExecutionResult {
                returncode: Some(0),
                stdout: b"late-output".to_vec(),
                stderr: Vec::new(),
                timed_out: false,
                cancelled: false,
            })
        }

        fn cancel(&self, _execution_id: &str) -> Result<(), crate::AgentError> {
            self.cancelled.store(true, Ordering::SeqCst);
            let mut released = self.released.lock().unwrap();
            *released = true;
            self.notified.notify_all();
            Ok(())
        }
    }

    #[test]
    fn cancelled_external_execution_is_not_committed_as_success() {
        let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
        let principal = Principal::new("agent", PrincipalKind::Agent).unwrap();
        let capability = Capability::new("tool.run", "tool:worker", Operation::Execute).unwrap();
        broker.grant(&principal, &[capability]);
        let audit = Arc::new(InMemoryAuditSink::new());
        let runtime = AgentRuntime {
            principal: principal.clone(),
            policy: broker,
            tools: Arc::new(TrustedToolRegistry::new()),
            audit: audit.clone(),
            observability: Arc::new(crate::observability::NoopObservabilitySink),
            credentials: None,
            initiator: None,
            require_external_delegation: false,
        };
        let executor = BlockingExecutor::new();
        let token = CancellationToken::new();
        let image = "python@sha256:".to_owned() + &"a".repeat(64);
        let request = ExternalExecutionRequest::new(
            "worker",
            &image,
            Vec::new(),
            BTreeMap::new(),
            None,
            Some("exec-cancel-1".to_owned()),
        )
        .unwrap();

        let cancel_token = token.clone();
        let cancel_thread = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            cancel_token.request_cancel("operator aborted the run");
        });

        let result = runtime
            .call_external_with_control(
                request,
                &executor,
                "tool.run",
                "tool:worker",
                None,
                None,
                None,
                Some(&token),
                Some("run-cancel-1"),
            )
            .unwrap();
        cancel_thread.join().unwrap();

        assert!(result.cancelled);
        assert!(result.value.is_none());
        assert!(executor.cancelled.load(Ordering::SeqCst));
        let events = audit.events();
        let outcomes: Vec<EventOutcome> = events.iter().map(|event| event.outcome).collect();
        assert!(outcomes.contains(&EventOutcome::Cancelled));
        assert!(!outcomes.contains(&EventOutcome::Succeeded));
        assert!(events
            .iter()
            .all(|event| event.run_id.as_deref() == Some("run-cancel-1")));
    }
}
