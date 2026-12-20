//! Governed document ingestion flow.
//!
//! Wraps the Kogwistar document parser with Kogwistar Agent policy
//! authorization and tamper-evident audit logging. Every ingestion is
//! gated on a delegated capability grant, and every authorization and
//! completion is recorded to the audit sink.

use std::sync::Arc;

use kogwistar_agent::audit::AuditSink;
use kogwistar_agent::policy_store::PolicyBroker;
use kogwistar_agent::security::{
    AuthorizationRequest, Capability, EventOutcome, EventPhase, Operation, Principal,
    ProvenanceEvent,
};
use kogwistar_store::GraphMutationStore;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::attachment_store::KogwistarAttachmentStore;
use crate::document_parser::{DocumentIngestReport, DocumentParserError, KogwistarDocumentParser};
use crate::governed_tool_registry::GovernedToolRegistry;

/// Governed document ingestion flow.
///
/// The flow authorizes the principal against a delegated capability before
/// reading the attachment, parsing it through the pinned parser worker, and
/// ingesting the validated graph into Kogwistar Core. Authorization and
/// completion events are recorded to the audit sink.
pub struct GovernedDocumentFlow<S> {
    parser: KogwistarDocumentParser<S>,
    attachments: KogwistarAttachmentStore<S>,
    broker: PolicyBroker,
    audit: Arc<dyn AuditSink>,
    principal: Principal,
    registry: GovernedToolRegistry,
}

impl<S: GraphMutationStore + Clone> GovernedDocumentFlow<S> {
    pub fn new(
        parser: KogwistarDocumentParser<S>,
        broker: PolicyBroker,
        audit: Arc<dyn AuditSink>,
        principal: Principal,
        registry: GovernedToolRegistry,
    ) -> Self {
        let workspace_id = parser
            .scope
            .workspace_id
            .as_deref()
            .unwrap_or("default")
            .to_owned();
        let attachments = KogwistarAttachmentStore::new(Arc::clone(&parser.store), workspace_id);
        Self {
            parser,
            attachments,
            broker,
            audit,
            principal,
            registry,
        }
    }

    /// Ingest a Markdown attachment under delegated policy authority.
    ///
    /// Returns a governance error if the principal is not authorized to parse
    /// the given attachment. All authorization outcomes are audited.
    pub async fn ingest_markdown_attachment(
        &self,
        file_id: &str,
        delegation: Option<&kogwistar_agent::security::Delegation>,
        request_id: &str,
    ) -> Result<DocumentIngestReport, DocumentParserError> {
        const PARSER_TOOL_ID: &str = "codex.attachments.ingest";
        let capability = Capability::new("document.parse", file_id, Operation::Write)
            .map_err(|e| DocumentParserError::Governance(e.to_string()))?;
        let tool = self
            .registry
            .get(PARSER_TOOL_ID)
            .map_err(DocumentParserError::Governance)?;
        if !tool.capabilities.iter().any(|tool_capability| {
            tool_capability.name == capability.name
                && tool_capability.operation == capability.operation
                && (tool_capability.resource == capability.resource
                    || tool_capability.resource == "kogwistar:attachment:*")
        }) {
            return Err(DocumentParserError::Governance(format!(
                "{PARSER_TOOL_ID} is not authorized for capability {}",
                capability.name
            )));
        }

        let delegation_cloned = delegation.cloned();
        let request = AuthorizationRequest {
            principal: self.principal.clone(),
            capability: capability.clone(),
            delegation: delegation_cloned,
            request_id: request_id.to_owned(),
        };

        let decision = self.broker.authorize(request);

        let auth_event = ProvenanceEvent {
            event_id: Uuid::new_v4().to_string(),
            principal: self.principal.clone(),
            capability: capability.clone(),
            operation: Operation::Write,
            resource: file_id.to_owned(),
            delegation_id: delegation.map(|d| d.delegation_id.clone()),
            decision: decision.clone(),
            parent_principal_id: delegation.map(|d| d.delegator.principal_id.clone()),
            executor_id: Some("governed-document-flow".to_owned()),
            phase: EventPhase::Authorization,
            outcome: if decision.allowed {
                EventOutcome::Allowed
            } else {
                EventOutcome::Denied
            },
            result_digest: None,
            occurred_at: chrono::Utc::now(),
            credential_id: None,
            initiator_principal_id: None,
            run_id: Some(request_id.to_owned()),
        };
        self.audit
            .append(auth_event)
            .map_err(|e| DocumentParserError::Governance(format!("audit write failed: {e}")))?;

        if !decision.allowed {
            return Err(DocumentParserError::Governance(format!(
                "principal {} is not authorized to parse attachment {}",
                self.principal.principal_id, file_id
            )));
        }

        let attachment = self
            .attachments
            .read_markdown_document(file_id)
            .await
            .map_err(DocumentParserError::Attachment)?;

        let report = self
            .parser
            .ingest_markdown(file_id, attachment.title.as_str(), attachment.text.as_str())
            .await;

        match report {
            Ok(report) => {
                self.append_completion(
                    file_id,
                    delegation,
                    &decision,
                    &capability,
                    request_id,
                    EventOutcome::Succeeded,
                    Some(format!(
                        "{:x}",
                        Sha256::digest(serde_json::to_vec(&report).unwrap_or_default().as_slice())
                    )),
                )?;
                Ok(report)
            }
            Err(error) => {
                self.append_completion(
                    file_id,
                    delegation,
                    &decision,
                    &capability,
                    request_id,
                    EventOutcome::Failed,
                    Some(format!(
                        "{:x}",
                        Sha256::digest(error.to_string().as_bytes())
                    )),
                )?;
                Err(error)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn append_completion(
        &self,
        file_id: &str,
        delegation: Option<&kogwistar_agent::security::Delegation>,
        decision: &kogwistar_agent::security::AuthorizationDecision,
        capability: &Capability,
        request_id: &str,
        outcome: EventOutcome,
        result_digest: Option<String>,
    ) -> Result<(), DocumentParserError> {
        let event = ProvenanceEvent {
            event_id: Uuid::new_v4().to_string(),
            principal: self.principal.clone(),
            capability: capability.clone(),
            operation: Operation::Write,
            resource: file_id.to_owned(),
            delegation_id: delegation.map(|d| d.delegation_id.clone()),
            decision: decision.clone(),
            parent_principal_id: delegation.map(|d| d.delegator.principal_id.clone()),
            executor_id: Some("kogwistar-codex-parser-worker".to_owned()),
            phase: EventPhase::Completion,
            outcome,
            result_digest,
            occurred_at: chrono::Utc::now(),
            credential_id: None,
            initiator_principal_id: None,
            run_id: Some(request_id.to_owned()),
        };
        self.audit.append(event).map_err(|error| {
            DocumentParserError::Governance(format!("audit write failed: {error}"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_is_constructible() {
        let _ = GovernedToolRegistry::new();
    }
}
