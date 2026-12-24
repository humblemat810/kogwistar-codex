//! Agent control queue over Kogwistar core's durable lane messaging.
//!
//! Core owns the control plane: the policies, the projected inbox, the
//! claim/ack lease, the idempotency key, and the durable store.  This module
//! only maps the agent's control item onto a lane message and back.
//!
//! The store is supplied by the host, so a deployment chooses the durable
//! backend (SQLite or PostgreSQL) and the in-memory store stays a test
//! double.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use kogwistar_store::{
    LaneMessageClaimFilter, LaneMessageFilter, LaneMessageWriteStore, NewProjectedLaneMessage,
    ProjectedLaneMessage,
};
use serde::{Deserialize, Serialize};

pub use kogwistar_core_agent::{ControlPointSpec, ControlPolicy};

pub const CONTROL_POLICIES: [ControlPolicy; 3] = [
    ControlPolicy::Steer,
    ControlPolicy::Queue,
    ControlPolicy::CancelAndReplace,
];
pub const CONTROL_SOURCES: [&str; 2] = ["human", "agent"];
pub const CONTROL_STATUSES: [&str; 4] = ["queued", "claimed", "applied", "cancelled"];

const TERMINAL_MESSAGE_STATUSES: [&str; 4] = ["completed", "failed", "cancelled", "dead-letter"];

/// One queued control item awaiting delivery to a run.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ControlItem {
    pub item_id: String,
    pub run_id: String,
    pub source: String,
    pub policy: ControlPolicy,
    pub content: String,
    pub source_queue: String,
    pub origin_turn_id: Option<String>,
    pub created_at: String,
    pub status: String,
    pub claimed_by: Option<String>,
    pub lane_message_id: Option<String>,
}

impl ControlItem {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        item_id: &str,
        run_id: &str,
        source: &str,
        policy: ControlPolicy,
        content: &str,
        source_queue: &str,
        origin_turn_id: Option<String>,
        created_at: &str,
    ) -> Result<Self, crate::AgentError> {
        if item_id.trim().is_empty() {
            return Err(crate::AgentError::InvalidRequest(
                "control item_id is required".to_owned(),
            ));
        }
        if run_id.trim().is_empty() {
            return Err(crate::AgentError::InvalidRequest(
                "control run_id is required".to_owned(),
            ));
        }
        if !CONTROL_SOURCES.contains(&source) {
            return Err(crate::AgentError::InvalidRequest(
                "control source must be human or agent".to_owned(),
            ));
        }
        if source_queue.trim().is_empty() {
            return Err(crate::AgentError::InvalidRequest(
                "control source_queue is required".to_owned(),
            ));
        }
        Ok(Self {
            item_id: item_id.to_owned(),
            run_id: run_id.to_owned(),
            source: source.to_owned(),
            policy,
            content: content.to_owned(),
            source_queue: source_queue.to_owned(),
            origin_turn_id,
            created_at: created_at.to_owned(),
            status: "queued".to_owned(),
            claimed_by: None,
            lane_message_id: None,
        })
    }

    /// The lane message type this item is projected onto.
    pub fn message_type(&self) -> String {
        format!("agent.{}", self.policy)
    }
}

/// The agent's control queue seam.
pub trait ControlQueue: Send + Sync {
    fn submit(&self, item: &ControlItem) -> Result<ControlItem, crate::AgentError>;
    fn claim(&self, run_id: &str, claimer: &str) -> Result<Option<ControlItem>, crate::AgentError>;
    fn complete(&self, item: &ControlItem, status: &str) -> Result<(), crate::AgentError>;
    fn pending(&self, run_id: &str) -> Result<Vec<ControlItem>, crate::AgentError>;
}

#[derive(Default)]
struct MemoryState {
    items: HashMap<String, ControlItem>,
    order: Vec<String>,
}

/// Process-local control queue for tests and explicitly ephemeral agents.
#[derive(Default)]
pub struct MemoryControlQueue {
    state: Mutex<MemoryState>,
}

impl MemoryControlQueue {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ControlQueue for MemoryControlQueue {
    fn submit(&self, item: &ControlItem) -> Result<ControlItem, crate::AgentError> {
        let mut state = self.state.lock().unwrap();
        if !state.order.contains(&item.item_id) {
            state.order.push(item.item_id.clone());
        }
        state.items.insert(item.item_id.clone(), item.clone());
        Ok(item.clone())
    }

    fn claim(&self, run_id: &str, claimer: &str) -> Result<Option<ControlItem>, crate::AgentError> {
        let mut state = self.state.lock().unwrap();
        for item_id in state.order.clone() {
            let Some(item) = state.items.get(&item_id) else {
                continue;
            };
            if item.run_id == run_id && item.status == "queued" {
                let mut claimed = item.clone();
                claimed.status = "claimed".to_owned();
                claimed.claimed_by = Some(claimer.to_owned());
                state.items.insert(item_id, claimed.clone());
                return Ok(Some(claimed));
            }
        }
        Ok(None)
    }

    fn complete(&self, item: &ControlItem, status: &str) -> Result<(), crate::AgentError> {
        let mut state = self.state.lock().unwrap();
        let mut completed = item.clone();
        completed.status = status.to_owned();
        state.items.insert(item.item_id.clone(), completed);
        Ok(())
    }

    fn pending(&self, run_id: &str) -> Result<Vec<ControlItem>, crate::AgentError> {
        let state = self.state.lock().unwrap();
        Ok(state
            .order
            .iter()
            .filter_map(|item_id| state.items.get(item_id))
            .filter(|item| item.run_id == run_id && item.status == "queued")
            .cloned()
            .collect())
    }
}

/// Agent control queue over a Kogwistar core lane-message store.
///
/// The store is generic because core's lane-store contract uses `impl Future`
/// methods and is therefore not object safe.  The caller supplies the store
/// and a runtime handle that bridges the async store into the agent's
/// synchronous runtime.
pub struct StoreControlQueue<S: LaneMessageWriteStore> {
    store: Arc<S>,
    runtime: tokio::runtime::Handle,
    spec: ControlPointSpec,
    namespace: String,
    sender_id: String,
    recipient_id: String,
    conversation_id: String,
}

impl<S: LaneMessageWriteStore> StoreControlQueue<S> {
    pub fn new(
        store: Arc<S>,
        runtime: tokio::runtime::Handle,
        spec: ControlPointSpec,
        namespace: &str,
        sender_id: &str,
        recipient_id: &str,
        conversation_id: &str,
    ) -> Result<Self, crate::AgentError> {
        spec.validate()
            .map_err(|error| crate::AgentError::InvalidRequest(error.to_string()))?;
        Ok(Self {
            store,
            runtime,
            spec,
            namespace: namespace.to_owned(),
            sender_id: sender_id.to_owned(),
            recipient_id: recipient_id.to_owned(),
            conversation_id: conversation_id.to_owned(),
        })
    }

    fn lane_filter(&self, run_id: &str) -> LaneMessageFilter {
        LaneMessageFilter {
            namespace: Some(self.namespace.clone()),
            inbox_id: Some(self.spec.resolved_inbox_id(run_id)),
            limit: 1000,
            newest_first: false,
            ..LaneMessageFilter::default()
        }
    }

    fn is_accepted(&self, row: &ProjectedLaneMessage) -> bool {
        self.spec.accepted_message_types.contains(&row.msg_type)
            && !TERMINAL_MESSAGE_STATUSES.contains(&row.status.as_str())
    }
}

impl<S: LaneMessageWriteStore> ControlQueue for StoreControlQueue<S> {
    fn submit(&self, item: &ControlItem) -> Result<ControlItem, crate::AgentError> {
        let payload = serde_json::json!({
            "item_id": item.item_id,
            "run_id": item.run_id,
            "source": item.source,
            "policy": item.policy.to_string(),
            "content": item.content,
            "source_queue": item.source_queue,
            "origin_turn_id": item.origin_turn_id,
        });
        let now = chrono::Utc::now().timestamp();
        let row = NewProjectedLaneMessage {
            message_id: uuid::Uuid::new_v4().simple().to_string(),
            namespace: self.namespace.clone(),
            purpose: "agent_control".to_owned(),
            inbox_id: self.spec.resolved_inbox_id(&item.run_id),
            conversation_id: self.conversation_id.clone(),
            recipient_id: self.recipient_id.clone(),
            sender_id: self.sender_id.clone(),
            msg_type: item.message_type(),
            status: "pending".to_owned(),
            created_at: now,
            available_at: now,
            run_id: Some(item.run_id.clone()),
            step_id: None,
            correlation_id: Some(item.item_id.clone()),
            payload_json: Some(payload.to_string()),
            error_json: None,
        };
        self.runtime
            .block_on(self.store.project_lane_message(row.clone()))
            .map_err(|error| crate::AgentError::InvalidRequest(error.to_string()))?;
        Ok(ControlItem {
            lane_message_id: Some(row.message_id),
            ..item.clone()
        })
    }

    fn claim(&self, run_id: &str, claimer: &str) -> Result<Option<ControlItem>, crate::AgentError> {
        let rows = self
            .runtime
            .block_on(self.store.projected_lane_messages(self.lane_filter(run_id)))
            .map_err(|error| crate::AgentError::InvalidRequest(error.to_string()))?;
        let Some(candidate) = rows.iter().find(|row| self.is_accepted(row)) else {
            return Ok(None);
        };
        let filter = LaneMessageClaimFilter {
            namespace: self.namespace.clone(),
            inbox_id: self.spec.resolved_inbox_id(run_id),
            claimed_by: claimer.to_owned(),
            message_ids: Some(vec![candidate.message_id.clone()]),
            run_id: Some(run_id.to_owned()),
            msg_type: Some(candidate.msg_type.clone()),
            recipient_id: Some(self.recipient_id.clone()),
            limit: 1,
            lease_seconds: self.spec.lease_seconds,
        };
        let claimed = self
            .runtime
            .block_on(self.store.claim_projected_lane_messages_filtered(filter))
            .map_err(|error| crate::AgentError::InvalidRequest(error.to_string()))?;
        Ok(claimed.first().map(|row| self.item_from_row(row)))
    }

    fn complete(&self, item: &ControlItem, status: &str) -> Result<(), crate::AgentError> {
        let Some(message_id) = item.lane_message_id.as_deref() else {
            return Ok(());
        };
        if status == "applied" {
            if let Some(claimed_by) = item.claimed_by.as_deref() {
                self.runtime
                    .block_on(
                        self.store
                            .ack_projected_lane_message(message_id, claimed_by),
                    )
                    .map_err(|error| crate::AgentError::InvalidRequest(error.to_string()))?;
            }
            return Ok(());
        }
        self.runtime
            .block_on(
                self.store
                    .update_projected_lane_message_status(message_id, status, None),
            )
            .map_err(|error| crate::AgentError::InvalidRequest(error.to_string()))
    }

    fn pending(&self, run_id: &str) -> Result<Vec<ControlItem>, crate::AgentError> {
        let rows = self
            .runtime
            .block_on(self.store.projected_lane_messages(self.lane_filter(run_id)))
            .map_err(|error| crate::AgentError::InvalidRequest(error.to_string()))?;
        Ok(rows
            .iter()
            .filter(|row| self.is_accepted(row))
            .map(|row| self.item_from_row(row))
            .collect())
    }
}

impl<S: LaneMessageWriteStore> StoreControlQueue<S> {
    fn item_from_row(&self, row: &ProjectedLaneMessage) -> ControlItem {
        let payload: serde_json::Value = row
            .payload_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or(serde_json::Value::Null);
        let text = |key: &str| {
            payload
                .get(key)
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_owned()
        };
        let policy = match payload.get("policy").and_then(serde_json::Value::as_str) {
            Some("queue") => ControlPolicy::Queue,
            Some("cancel_and_replace") => ControlPolicy::CancelAndReplace,
            _ => ControlPolicy::Steer,
        };
        ControlItem {
            item_id: text("item_id"),
            run_id: text("run_id"),
            source: text("source"),
            policy,
            content: text("content"),
            source_queue: text("source_queue"),
            origin_turn_id: payload
                .get("origin_turn_id")
                .and_then(serde_json::Value::as_str)
                .map(|value| value.to_owned()),
            created_at: chrono::DateTime::from_timestamp(row.created_at, 0)
                .unwrap_or_else(chrono::Utc::now)
                .to_rfc3339(),
            status: "claimed".to_owned(),
            claimed_by: row.claimed_by.clone(),
            lane_message_id: Some(row.message_id.clone()),
        }
    }
}

/// A control queue supplied by a host; the agent never discovers one itself.
pub type SharedControlQueue = Arc<dyn ControlQueue>;
