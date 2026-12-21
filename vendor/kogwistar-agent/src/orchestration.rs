//! Bounded model orchestration contracts.

use crate::runtime::ExecutionResult;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ModelMessage {
    pub role: String,
    pub content: String,
}

impl ModelMessage {
    pub fn new(role: &str, content: &str) -> Result<Self, crate::AgentError> {
        if !matches!(role, "system" | "user" | "assistant" | "tool") {
            return Err(crate::AgentError::InvalidRequest(format!(
                "invalid model message role: {role}"
            )));
        }
        if content.is_empty() {
            return Err(crate::AgentError::InvalidRequest(
                "model message content is required".to_owned(),
            ));
        }
        Ok(Self {
            role: role.to_owned(),
            content: content.to_owned(),
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ModelRequest {
    pub messages: Vec<ModelMessage>,
    pub tools: Vec<serde_json::Value>,
    pub policy_revision: String,
    pub max_response_bytes: usize,
}

impl ModelRequest {
    pub fn new(
        messages: Vec<ModelMessage>,
        tools: Vec<serde_json::Value>,
        policy_revision: &str,
        max_response_bytes: usize,
    ) -> Result<Self, crate::AgentError> {
        if messages.is_empty() {
            return Err(crate::AgentError::InvalidRequest(
                "model request requires at least one message".to_owned(),
            ));
        }
        if max_response_bytes == 0 {
            return Err(crate::AgentError::InvalidRequest(
                "max_response_bytes must be positive".to_owned(),
            ));
        }
        let encoded = serde_json::to_vec(&messages)?;
        if encoded.len() > max_response_bytes {
            return Err(crate::AgentError::InvalidRequest(
                "model request exceeds the configured message limit".to_owned(),
            ));
        }
        Ok(Self {
            messages,
            tools,
            policy_revision: policy_revision.to_owned(),
            max_response_bytes,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ModelUsage {
    pub input_tokens: u32,
    pub output_tokens: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ActionProposal {
    pub kind: String,
    pub tool_id: String,
    pub capability_name: String,
    pub resource: String,
    pub operation: String,
    pub arguments: serde_json::Value,
    pub image: Option<String>,
    pub argv: Option<Vec<String>>,
}

impl ActionProposal {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        kind: &str,
        tool_id: &str,
        capability_name: &str,
        resource: &str,
        operation: &str,
        arguments: serde_json::Value,
        image: Option<String>,
        argv: Option<Vec<String>>,
    ) -> Result<Self, crate::AgentError> {
        if tool_id.is_empty() || tool_id != tool_id.trim() {
            return Err(crate::AgentError::InvalidRequest(
                "proposal tool_id must be canonical".to_owned(),
            ));
        }
        if capability_name.is_empty() || resource.is_empty() {
            return Err(crate::AgentError::InvalidRequest(
                "proposal capability and resource are required".to_owned(),
            ));
        }
        if !matches!(kind, "trusted" | "external" | "mcp") {
            return Err(crate::AgentError::InvalidRequest(format!(
                "invalid action kind: {kind}"
            )));
        }
        if !matches!(operation, "read" | "write" | "execute" | "delegate") {
            return Err(crate::AgentError::InvalidRequest(format!(
                "invalid action operation: {operation}"
            )));
        }
        if kind == "trusted" && (image.is_some() || argv.is_some()) {
            return Err(crate::AgentError::InvalidRequest(
                "trusted proposals cannot contain external execution fields".to_owned(),
            ));
        }
        if kind != "trusted" && image.is_none() {
            return Err(crate::AgentError::InvalidRequest(
                "external proposals require a digest-pinned image".to_owned(),
            ));
        }
        Ok(Self {
            kind: kind.to_owned(),
            tool_id: tool_id.to_owned(),
            capability_name: capability_name.to_owned(),
            resource: resource.to_owned(),
            operation: operation.to_owned(),
            arguments,
            image,
            argv,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ActionIntent {
    pub proposal: ActionProposal,
    pub response_id: String,
    pub proposal_index: u32,
    pub run_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ModelResponse {
    pub response_id: String,
    pub text: String,
    pub proposals: Vec<ActionProposal>,
    pub usage: Option<ModelUsage>,
}

impl ModelResponse {
    pub fn new(
        response_id: &str,
        text: &str,
        proposals: Vec<ActionProposal>,
        usage: Option<ModelUsage>,
    ) -> Result<Self, crate::AgentError> {
        if response_id.trim().is_empty() {
            return Err(crate::AgentError::InvalidRequest(
                "model response_id is required".to_owned(),
            ));
        }
        Ok(Self {
            response_id: response_id.to_owned(),
            text: text.to_owned(),
            proposals,
            usage,
        })
    }
}

pub trait ModelProvider: Send + Sync {
    fn complete(&self, request: ModelRequest) -> Result<ModelResponse, crate::AgentError>;

    /// Report whether this provider implements the steer seam.
    fn accepts_control(&self) -> bool {
        false
    }

    /// Complete one turn with an optional steer delivered at the seam.
    fn complete_with_control(
        &self,
        request: ModelRequest,
        _control: Option<&crate::control::ControlItem>,
    ) -> Result<ModelResponse, crate::AgentError> {
        self.complete(request)
    }
}

pub trait ExternalActionDispatcher: Send + Sync {
    fn dispatch(&self, intent: ActionIntent) -> Result<ExecutionResult, crate::AgentError>;
}

pub struct AgentOrchestrator {
    pub runtime: std::sync::Arc<crate::runtime::AgentRuntime>,
    pub provider: std::sync::Arc<dyn ModelProvider>,
    pub max_steps: u32,
    pub max_messages: usize,
    pub max_tool_result_bytes: usize,
    pub max_response_bytes: usize,
}

impl AgentOrchestrator {
    pub fn new(
        runtime: std::sync::Arc<crate::runtime::AgentRuntime>,
        provider: std::sync::Arc<dyn ModelProvider>,
        max_steps: u32,
        max_messages: usize,
        max_tool_result_bytes: usize,
        max_response_bytes: usize,
    ) -> Result<Self, crate::AgentError> {
        if max_steps == 0
            || max_messages == 0
            || max_tool_result_bytes == 0
            || max_response_bytes == 0
        {
            return Err(crate::AgentError::InvalidRequest(
                "orchestration limits must be positive".to_owned(),
            ));
        }
        Ok(Self {
            runtime,
            provider,
            max_steps,
            max_messages,
            max_tool_result_bytes,
            max_response_bytes,
        })
    }

    pub fn run(
        &self,
        messages: Vec<ModelMessage>,
        tools: Vec<serde_json::Value>,
        external: Option<&dyn ExternalActionDispatcher>,
    ) -> Result<AgentRunResult, crate::AgentError> {
        self.run_with_control(messages, tools, external, None, None)
    }

    pub fn run_with_control(
        &self,
        messages: Vec<ModelMessage>,
        tools: Vec<serde_json::Value>,
        external: Option<&dyn ExternalActionDispatcher>,
        run_id: Option<&str>,
        cancel: Option<&crate::cancellation::CancellationToken>,
    ) -> Result<AgentRunResult, crate::AgentError> {
        self.run_governed(messages, tools, external, run_id, cancel, None, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_governed(
        &self,
        messages: Vec<ModelMessage>,
        tools: Vec<serde_json::Value>,
        external: Option<&dyn ExternalActionDispatcher>,
        run_id: Option<&str>,
        cancel: Option<&crate::cancellation::CancellationToken>,
        control: Option<&dyn crate::control::ControlQueue>,
        turns: Option<&dyn crate::turns::TurnRecorder>,
    ) -> Result<AgentRunResult, crate::AgentError> {
        let result =
            self.run_governed_inner(messages, tools, external, run_id, cancel, control, turns)?;
        Self::record_observability(
            self,
            "run.finished",
            Some(&result.run_id),
            serde_json::json!({
                "stopped_reason": result.stopped_reason,
                "response_count": result.responses.len(),
                "execution_count": result.executions.len(),
            }),
        );
        Ok(result)
    }

    #[allow(clippy::too_many_arguments)]
    fn run_governed_inner(
        &self,
        messages: Vec<ModelMessage>,
        tools: Vec<serde_json::Value>,
        external: Option<&dyn ExternalActionDispatcher>,
        run_id: Option<&str>,
        cancel: Option<&crate::cancellation::CancellationToken>,
        control: Option<&dyn crate::control::ControlQueue>,
        turns: Option<&dyn crate::turns::TurnRecorder>,
    ) -> Result<AgentRunResult, crate::AgentError> {
        let mut context = messages;
        let mut responses = Vec::new();
        let mut executions = Vec::new();
        let mut final_text = String::new();
        let run_id = run_id
            .map(|value| value.to_owned())
            .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
        let mut pending_turn: Option<(String, String)> = None;
        let mut turn_index = 0_u64;
        let mut steer_item: Option<crate::control::ControlItem> = None;
        Self::record_observability(
            self,
            "run.started",
            Some(&run_id),
            serde_json::json!({
                    "message_count": context.len(),
                "tool_count": tools.len(),
                "max_steps": self.max_steps,
            }),
        );
        for _ in 0..self.max_steps {
            if cancel.is_some_and(|token| token.is_cancelled()) {
                Self::record_aborted(turns, &pending_turn, &run_id)?;
                return Ok(AgentRunResult {
                    final_text,
                    responses,
                    executions,
                    stopped_reason: "cancelled".to_owned(),
                    run_id,
                });
            }
            if context.len() > self.max_messages {
                return Ok(AgentRunResult {
                    final_text,
                    responses,
                    executions,
                    stopped_reason: "blocked".to_owned(),
                    run_id,
                });
            }
            let control_item = Self::claim_control(control, &run_id)?;
            if let Some(item) = control_item {
                Self::record_observability(
                    self,
                    "control.claimed",
                    Some(&run_id),
                    serde_json::json!({
                        "item_id": item.item_id,
                        "source": item.source,
                        "policy": item.policy,
                        "source_queue": item.source_queue,
                    }),
                );
                if pending_turn.is_some() && Self::interrupts(&item) {
                    Self::record_interrupted(turns, &pending_turn, &item)?;
                    turn_index += 1;
                }
                Self::record_control_turn(turns, &item)?;
                if item.policy == crate::control::ControlPolicy::CancelAndReplace {
                    Self::complete_control(control, &item)?;
                    return Ok(AgentRunResult {
                        final_text,
                        responses,
                        executions,
                        stopped_reason: "cancelled".to_owned(),
                        run_id,
                    });
                }
                if self.provider.accepts_control()
                    && item.policy == crate::control::ControlPolicy::Steer
                {
                    steer_item = Some(item.clone());
                } else {
                    context.push(ModelMessage {
                        role: "user".to_owned(),
                        content: item.content.clone(),
                    });
                }
                Self::complete_control(control, &item)?;
                Self::record_observability(
                    self,
                    "control.completed",
                    Some(&run_id),
                    serde_json::json!({
                        "item_id": item.item_id,
                        "policy": item.policy,
                        "status": "applied",
                    }),
                );
            }
            let request = ModelRequest::new(
                context.clone(),
                tools.clone(),
                &self.runtime.policy.policy_revision(),
                1_048_576,
            )?;
            Self::record_observability(
                self,
                "model.request",
                Some(&run_id),
                serde_json::json!({
                    "message_count": request.messages.len(),
                    "tool_count": request.tools.len(),
                    "policy_revision": request.policy_revision,
                }),
            );
            let response = match steer_item.take() {
                Some(item) => match self.provider.complete_with_control(request, Some(&item)) {
                    Ok(response) => response,
                    Err(error) => {
                        Self::record_observability(
                            self,
                            "model.error",
                            Some(&run_id),
                            serde_json::json!({"error": error.to_string()}),
                        );
                        return Err(error);
                    }
                },
                None => match self.provider.complete(request) {
                    Ok(response) => response,
                    Err(error) => {
                        Self::record_observability(
                            self,
                            "model.error",
                            Some(&run_id),
                            serde_json::json!({"error": error.to_string()}),
                        );
                        return Err(error);
                    }
                },
            };
            Self::record_observability(
                self,
                "model.response",
                Some(&run_id),
                serde_json::json!({
                    "response_id": response.response_id,
                    "proposal_count": response.proposals.len(),
                    "text_bytes": response.text.len(),
                }),
            );
            responses.push(response.clone());
            if Self::response_size(&response) > self.max_response_bytes {
                return Ok(AgentRunResult {
                    final_text: String::new(),
                    responses,
                    executions,
                    stopped_reason: "blocked".to_owned(),
                    run_id,
                });
            }
            pending_turn = Some((format!("{run_id}:turn:{turn_index}"), response.text.clone()));
            final_text = response.text;
            let arrived = Self::claim_control(control, &run_id)?;
            if let Some(item) = arrived {
                if Self::interrupts(&item) {
                    Self::record_interrupted(turns, &pending_turn, &item)?;
                    pending_turn = None;
                    turn_index += 1;
                }
                Self::record_control_turn(turns, &item)?;
                if item.policy == crate::control::ControlPolicy::CancelAndReplace {
                    Self::complete_control(control, &item)?;
                    return Ok(AgentRunResult {
                        final_text,
                        responses,
                        executions,
                        stopped_reason: "cancelled".to_owned(),
                        run_id,
                    });
                }
                if self.provider.accepts_control()
                    && item.policy == crate::control::ControlPolicy::Steer
                {
                    steer_item = Some(item.clone());
                } else {
                    context.push(ModelMessage {
                        role: "user".to_owned(),
                        content: item.content.clone(),
                    });
                }
                Self::complete_control(control, &item)?;
            }
            if response.proposals.is_empty() {
                if pending_turn.is_some() {
                    Self::record_completed(turns, &pending_turn)?;
                }
                return Ok(AgentRunResult {
                    final_text,
                    responses,
                    executions,
                    stopped_reason: "completed".to_owned(),
                    run_id,
                });
            }
            for (index, proposal) in response.proposals.iter().enumerate() {
                if cancel.is_some_and(|token| token.is_cancelled()) {
                    Self::record_aborted(turns, &pending_turn, &run_id)?;
                    return Ok(AgentRunResult {
                        final_text,
                        responses,
                        executions,
                        stopped_reason: "cancelled".to_owned(),
                        run_id,
                    });
                }
                let intent = ActionIntent {
                    proposal: proposal.clone(),
                    response_id: response.response_id.clone(),
                    proposal_index: index as u32,
                    run_id: Some(run_id.clone()),
                };
                let result = if proposal.kind == "trusted" {
                    let operation = match proposal.operation.as_str() {
                        "read" => crate::security::Operation::Read,
                        "write" => crate::security::Operation::Write,
                        "execute" => crate::security::Operation::Execute,
                        _ => crate::security::Operation::Delegate,
                    };
                    self.runtime.call_with_control(
                        &proposal.tool_id,
                        proposal.arguments.clone(),
                        &proposal.capability_name,
                        &proposal.resource,
                        operation,
                        cancel,
                        Some(&run_id),
                    )?
                } else {
                    let Some(external) = external else {
                        return Ok(AgentRunResult {
                            final_text,
                            responses,
                            executions,
                            stopped_reason: "blocked".to_owned(),
                            run_id,
                        });
                    };
                    external.dispatch(intent)?
                };
                if result.cancelled {
                    return Ok(AgentRunResult {
                        final_text,
                        responses,
                        executions,
                        stopped_reason: "cancelled".to_owned(),
                        run_id,
                    });
                }
                context.push(Self::result_message(self, &result));
                executions.push(result);
            }
        }
        if cancel.is_some_and(|token| token.is_cancelled()) {
            return Ok(AgentRunResult {
                final_text,
                responses,
                executions,
                stopped_reason: "cancelled".to_owned(),
                run_id,
            });
        }
        Ok(AgentRunResult {
            final_text,
            responses,
            executions,
            stopped_reason: "max_steps".to_owned(),
            run_id,
        })
    }

    fn claim_control(
        control: Option<&dyn crate::control::ControlQueue>,
        run_id: &str,
    ) -> Result<Option<crate::control::ControlItem>, crate::AgentError> {
        match control {
            Some(queue) => queue.claim(run_id, run_id),
            None => Ok(None),
        }
    }

    fn record_observability(
        &self,
        name: &str,
        run_id: Option<&str>,
        attributes: serde_json::Value,
    ) {
        let event = match crate::observability::ObservabilityEvent::new(
            name,
            run_id.map(str::to_owned),
            attributes,
        ) {
            Ok(event) => event,
            Err(error) => crate::observability::ObservabilityEvent::new(
                "observability.invalid",
                run_id.map(str::to_owned),
                serde_json::json!({"error": error.to_string()}),
            )
            .unwrap(),
        };
        if let Err(error) = self.runtime.observability.record(event) {
            tracing::warn!(error = %error, "observability sink failed");
        }
    }

    fn complete_control(
        control: Option<&dyn crate::control::ControlQueue>,
        item: &crate::control::ControlItem,
    ) -> Result<(), crate::AgentError> {
        match control {
            Some(queue) => queue.complete(item, "applied"),
            None => Ok(()),
        }
    }

    /// A human's input, or an explicit replacement, displaces the turn.
    fn interrupts(item: &crate::control::ControlItem) -> bool {
        item.policy == crate::control::ControlPolicy::CancelAndReplace || item.source == "human"
    }

    fn record_control_turn(
        turns: Option<&dyn crate::turns::TurnRecorder>,
        item: &crate::control::ControlItem,
    ) -> Result<(), crate::AgentError> {
        let Some(turns) = turns else {
            return Ok(());
        };
        let turn = crate::turns::TurnRecord::new(
            &format!("{}:control:{}", item.run_id, item.item_id),
            "user",
            &item.content,
            false,
            None,
            &item.source,
            &item.source_queue,
        )?;
        turns.record(&turn)
    }

    fn record_interrupted(
        turns: Option<&dyn crate::turns::TurnRecorder>,
        pending_turn: &Option<(String, String)>,
        item: &crate::control::ControlItem,
    ) -> Result<(), crate::AgentError> {
        let (Some(turns), Some((turn_id, content))) = (turns, pending_turn) else {
            return Ok(());
        };
        let kind = if item.policy == crate::control::ControlPolicy::CancelAndReplace {
            crate::turns::InterruptionKind::Cancel
        } else {
            crate::turns::InterruptionKind::Steer
        };
        let interruption = crate::turns::Interruption::new(
            kind,
            item.origin_turn_id
                .as_deref()
                .unwrap_or(item.source_queue.as_str()),
            &chrono::Utc::now().to_rfc3339(),
            &item.policy.to_string(),
        )?;
        let source = if item.source == "human" {
            "human"
        } else {
            "agent"
        };
        let turn = crate::turns::TurnRecord::new(
            turn_id,
            "assistant",
            content,
            true,
            Some(interruption),
            source,
            &item.source_queue,
        )?;
        turns.record(&turn)
    }

    fn record_completed(
        turns: Option<&dyn crate::turns::TurnRecorder>,
        pending_turn: &Option<(String, String)>,
    ) -> Result<(), crate::AgentError> {
        let (Some(turns), Some((turn_id, content))) = (turns, pending_turn) else {
            return Ok(());
        };
        let turn =
            crate::turns::TurnRecord::new(turn_id, "assistant", content, false, None, "agent", "")?;
        turns.record(&turn)
    }

    fn record_aborted(
        turns: Option<&dyn crate::turns::TurnRecorder>,
        pending_turn: &Option<(String, String)>,
        run_id: &str,
    ) -> Result<(), crate::AgentError> {
        let (Some(turns), Some((turn_id, content))) = (turns, pending_turn) else {
            return Ok(());
        };
        let interruption = crate::turns::Interruption::new(
            crate::turns::InterruptionKind::Abort,
            run_id,
            &chrono::Utc::now().to_rfc3339(),
            "run cancelled",
        )?;
        let turn = crate::turns::TurnRecord::new(
            turn_id,
            "assistant",
            content,
            true,
            Some(interruption),
            "agent",
            "",
        )?;
        turns.record(&turn)
    }

    fn response_size(response: &ModelResponse) -> usize {
        let payload = serde_json::json!({
            "response_id": response.response_id,
            "text": response.text,
            "proposals": response.proposals.iter().map(|proposal| serde_json::json!({
                "kind": proposal.kind,
                "tool_id": proposal.tool_id,
                "capability_name": proposal.capability_name,
                "resource": proposal.resource,
                "operation": proposal.operation,
                "arguments": proposal.arguments,
                "image": proposal.image,
                "argv": proposal.argv,
            })).collect::<Vec<_>>(),
        });
        serde_json::to_vec(&payload)
            .map(|payload| payload.len())
            .unwrap_or(usize::MAX)
    }

    fn result_message(&self, result: &ExecutionResult) -> ModelMessage {
        let value = match result.value.as_ref() {
            Some(value) => serde_json::to_string(value).unwrap_or_default(),
            None => String::new(),
        };
        let mut payload = serde_json::json!({
            "trust": "untrusted",
            "tool_id": result.tool_id,
            "error": result.error,
            "provenance_event_id": result.provenance.event_id,
        });
        if result.value.is_some() {
            payload["result"] = serde_json::Value::String(value);
        }
        let content = serde_json::to_string(&payload).unwrap_or_default();
        let content = if content.len() > self.max_tool_result_bytes {
            let mut end = self.max_tool_result_bytes;
            while end > 0 && !content.is_char_boundary(end) {
                end -= 1;
            }
            content[..end].to_owned()
        } else {
            content
        };
        ModelMessage {
            role: "tool".to_owned(),
            content: content
                .bytes()
                .take(self.max_tool_result_bytes)
                .map(|byte| byte as char)
                .collect(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AgentRunResult {
    pub final_text: String,
    pub responses: Vec<ModelResponse>,
    pub executions: Vec<ExecutionResult>,
    pub stopped_reason: String,
    pub run_id: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admission::TrustedToolRegistry;
    use crate::audit::InMemoryAuditSink;
    use crate::policy_store::{MemoryPolicyStore, PolicyBroker};
    use crate::runtime::ExecutionResultValue;
    use crate::security::{
        AuthorizationDecision, EventOutcome, EventPhase, Operation, Principal, PrincipalKind,
        ProvenanceEvent,
    };
    use std::sync::Arc;

    #[test]
    fn orchestration_contracts_validate_messages_and_proposals() {
        assert!(ModelMessage::new("invalid", "content").is_err());
        assert!(ModelMessage::new("user", "").is_err());
        assert!(ModelRequest::new(Vec::new(), Vec::new(), "initial", 100).is_err());

        let message = ModelMessage::new("user", "content").unwrap();
        let oversized = ModelRequest::new(vec![message], Vec::new(), "initial", 8);
        assert!(oversized.is_err());

        assert!(ActionProposal::new(
            "trusted",
            "tool",
            "tool.execute",
            "tool:tool",
            "execute",
            serde_json::json!({}),
            Some("registry.example/app@sha256:".to_owned() + &"a".repeat(64)),
            None,
        )
        .is_err());
        assert!(ActionProposal::new(
            "external",
            "tool",
            "tool.execute",
            "tool:tool",
            "execute",
            serde_json::json!({}),
            None,
            None,
        )
        .is_err());
        assert!(ModelResponse::new(" ", "", Vec::new(), None).is_err());
    }

    #[test]
    fn result_message_truncates_utf8_safely_and_omits_missing_result() {
        let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
        let runtime = crate::runtime::AgentRuntime {
            principal: Principal::new("agent", PrincipalKind::Agent).unwrap(),
            policy: broker,
            tools: Arc::new(TrustedToolRegistry::new()),
            audit: Arc::new(InMemoryAuditSink::new()),
            observability: Arc::new(crate::observability::NoopObservabilitySink),
            credentials: None,
            initiator: None,
            require_external_delegation: false,
        };
        let orchestrator =
            AgentOrchestrator::new(Arc::new(runtime), Arc::new(FailingProvider), 1, 1, 12, 100)
                .unwrap();
        let decision = AuthorizationDecision {
            request_id: "request".to_owned(),
            allowed: true,
            reason: "ok".to_owned(),
            policy_revision: "initial".to_owned(),
        };
        let event = ProvenanceEvent {
            event_id: "event".to_owned(),
            principal: Principal::new("agent", PrincipalKind::Agent).unwrap(),
            capability: crate::security::Capability::new(
                "tool.execute",
                "tool:tool",
                Operation::Execute,
            )
            .unwrap(),
            operation: Operation::Execute,
            resource: "tool:tool".to_owned(),
            delegation_id: None,
            decision,
            parent_principal_id: None,
            executor_id: Some("trusted".to_owned()),
            phase: EventPhase::Authorization,
            outcome: EventOutcome::Allowed,
            result_digest: None,
            occurred_at: chrono::Utc::now(),
            credential_id: None,
            initiator_principal_id: None,
            run_id: None,
        };
        let result = ExecutionResult {
            request_id: "request".to_owned(),
            tool_id: "tool".to_owned(),
            value: Some(ExecutionResultValue::Trusted(serde_json::json!(
                "你好世界你好"
            ))),
            error: None,
            provenance: event,
            cancelled: false,
        };
        let message = orchestrator.result_message(&result);
        assert_eq!(message.content.len(), 12);
        assert!(std::str::from_utf8(message.content.as_bytes()).is_ok());

        let mut missing = result.clone();
        missing.value = None;
        let message = orchestrator.result_message(&missing);
        assert!(!message.content.contains("result"));
    }

    struct FailingProvider;

    impl ModelProvider for FailingProvider {
        fn complete(&self, _request: ModelRequest) -> Result<ModelResponse, crate::AgentError> {
            Err(crate::AgentError::InvalidRequest("not used".to_owned()))
        }
    }

    struct CountingProvider {
        calls: std::sync::atomic::AtomicUsize,
    }

    impl CountingProvider {
        fn new() -> Self {
            Self {
                calls: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    impl ModelProvider for CountingProvider {
        fn complete(&self, _request: ModelRequest) -> Result<ModelResponse, crate::AgentError> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(ModelResponse::new("response", "done", Vec::new(), None).unwrap())
        }
    }

    fn orchestrator_with(
        provider: Arc<dyn ModelProvider>,
    ) -> Result<AgentOrchestrator, crate::AgentError> {
        let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
        let runtime = crate::runtime::AgentRuntime {
            principal: Principal::new("agent", PrincipalKind::Agent).unwrap(),
            policy: broker,
            tools: Arc::new(TrustedToolRegistry::new()),
            audit: Arc::new(InMemoryAuditSink::new()),
            observability: Arc::new(crate::observability::NoopObservabilitySink),
            credentials: None,
            initiator: None,
            require_external_delegation: false,
        };
        AgentOrchestrator::new(Arc::new(runtime), provider, 2, 8, 1024, 4096)
    }

    #[test]
    fn orchestrator_reports_cancelled_before_any_execution() {
        let provider = Arc::new(CountingProvider::new());
        let orchestrator = orchestrator_with(provider.clone()).unwrap();
        let token = crate::cancellation::CancellationToken::new();
        token.request_cancel("operator aborted the run");

        let result = orchestrator
            .run_with_control(
                vec![ModelMessage::new("user", "go").unwrap()],
                Vec::new(),
                None,
                None,
                Some(&token),
            )
            .unwrap();

        assert_eq!(result.stopped_reason, "cancelled");
        assert!(result.executions.is_empty());
        assert!(!result.run_id.is_empty());
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[test]
    fn orchestrator_preserves_explicit_run_id_and_generates_unique_ones() {
        let orchestrator = orchestrator_with(Arc::new(CountingProvider::new())).unwrap();
        let messages = vec![ModelMessage::new("user", "go").unwrap()];

        let explicit = orchestrator
            .run_with_control(
                messages.clone(),
                Vec::new(),
                None,
                Some("run-explicit-1"),
                None,
            )
            .unwrap();
        assert_eq!(explicit.run_id, "run-explicit-1");
        assert_eq!(explicit.stopped_reason, "completed");

        let generated = orchestrator
            .run(messages.clone(), Vec::new(), None)
            .unwrap();
        let other = orchestrator.run(messages, Vec::new(), None).unwrap();
        assert!(!generated.run_id.is_empty());
        assert_ne!(generated.run_id, other.run_id);
    }
}
