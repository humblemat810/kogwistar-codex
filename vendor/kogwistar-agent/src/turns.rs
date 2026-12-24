//! Agent-owned conversation turn and interruption semantics.
//!
//! The agent owns the interruption marker.  The marker is deliberately
//! projected onto the conversation vocabulary core already accepts, so a
//! stored turn stays valid today and can move into core later without
//! rewriting it.

use std::collections::BTreeMap;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

pub const TURN_ROLES: [&str; 4] = ["user", "assistant", "system", "tool"];

/// Why an assistant turn ended without normal completion.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InterruptionKind {
    Steer,
    Cancel,
    Abort,
}

impl InterruptionKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            InterruptionKind::Steer => "steer",
            InterruptionKind::Cancel => "cancel",
            InterruptionKind::Abort => "abort",
        }
    }
}

/// The reason an assistant turn was displaced before it completed.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Interruption {
    pub kind: InterruptionKind,
    pub by: String,
    pub at: String,
    pub reason: String,
}

impl Interruption {
    pub fn new(
        kind: InterruptionKind,
        by: &str,
        at: &str,
        reason: &str,
    ) -> Result<Self, crate::AgentError> {
        if by.trim().is_empty() {
            return Err(crate::AgentError::InvalidRequest(
                "interruption by is required".to_owned(),
            ));
        }
        Ok(Self {
            kind,
            by: by.to_owned(),
            at: at.to_owned(),
            reason: reason.to_owned(),
        })
    }
}

/// One conversation turn in the agent-owned backbone.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TurnRecord {
    pub turn_id: String,
    pub role: String,
    pub content: String,
    pub interrupted: bool,
    pub interruption: Option<Interruption>,
    pub source: String,
    pub source_queue: String,
    pub metadata: BTreeMap<String, serde_json::Value>,
}

impl TurnRecord {
    pub fn new(
        turn_id: &str,
        role: &str,
        content: &str,
        interrupted: bool,
        interruption: Option<Interruption>,
        source: &str,
        source_queue: &str,
    ) -> Result<Self, crate::AgentError> {
        if turn_id.trim().is_empty() {
            return Err(crate::AgentError::InvalidRequest(
                "turn_id is required".to_owned(),
            ));
        }
        if !TURN_ROLES.contains(&role) {
            return Err(crate::AgentError::InvalidRequest(
                "turn role must be user, assistant, system, or tool".to_owned(),
            ));
        }
        if interrupted != interruption.is_some() {
            return Err(crate::AgentError::InvalidRequest(
                "interrupted and interruption must agree".to_owned(),
            ));
        }
        Ok(Self {
            turn_id: turn_id.to_owned(),
            role: role.to_owned(),
            content: content.to_owned(),
            interrupted,
            interruption,
            source: source.to_owned(),
            source_queue: source_queue.to_owned(),
            metadata: BTreeMap::new(),
        })
    }

    /// Project this turn onto the conversation vocabulary core accepts.
    pub fn to_conversation_node_fields(&self) -> serde_json::Value {
        let mut metadata = self.metadata.clone();
        if let Some(interruption) = &self.interruption {
            metadata.insert(
                "kogwistar_agent_interrupted".to_owned(),
                serde_json::Value::Bool(true),
            );
            metadata.insert(
                "kogwistar_agent_interruption_kind".to_owned(),
                serde_json::Value::String(interruption.kind.as_str().to_owned()),
            );
            metadata.insert(
                "kogwistar_agent_interrupted_by".to_owned(),
                serde_json::Value::String(interruption.by.clone()),
            );
            metadata.insert(
                "kogwistar_agent_interruption_reason".to_owned(),
                serde_json::Value::String(interruption.reason.clone()),
            );
            metadata.insert(
                "kogwistar_agent_interrupted_at".to_owned(),
                serde_json::Value::String(interruption.at.clone()),
            );
        }
        if !self.source_queue.is_empty() {
            metadata.insert(
                "kogwistar_agent_source_queue".to_owned(),
                serde_json::Value::String(self.source_queue.clone()),
            );
        }
        metadata.insert(
            "kogwistar_agent_source".to_owned(),
            serde_json::Value::String(self.source.clone()),
        );
        serde_json::json!({
            "label": self.turn_id,
            "type": "entity",
            "summary": self.content,
            "mentions": [],
            "role": self.role,
            "metadata": metadata,
        })
    }
}

/// Receives the turns a run produces.
pub trait TurnRecorder: Send + Sync {
    fn record(&self, turn: &TurnRecord) -> Result<(), crate::AgentError>;
}

/// Deterministic recorder; not a production durability guarantee.
#[derive(Default)]
pub struct InMemoryTurnRecorder {
    turns: Mutex<Vec<TurnRecord>>,
}

impl InMemoryTurnRecorder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn turns(&self) -> Vec<TurnRecord> {
        self.turns.lock().unwrap().clone()
    }
}

impl TurnRecorder for InMemoryTurnRecorder {
    fn record(&self, turn: &TurnRecord) -> Result<(), crate::AgentError> {
        self.turns.lock().unwrap().push(turn.clone());
        Ok(())
    }
}
