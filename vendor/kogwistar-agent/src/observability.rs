//! Application-level observability seam.
//!
//! Audit receipts are authority records and intentionally remain narrow.  This
//! module carries operational lifecycle telemetry: run boundaries, model calls,
//! and control-plane transitions.  The tracing implementation is the OpenTelemetry
//! hook: a deployment can attach `tracing-opentelemetry` to the subscriber to
//! export these spans/events without changing agent code.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Mutex;

use crate::AgentError;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ObservabilityEvent {
    pub event_id: String,
    pub occurred_at: DateTime<Utc>,
    pub run_id: Option<String>,
    pub name: String,
    pub attributes: Value,
}

impl ObservabilityEvent {
    pub fn new(name: &str, run_id: Option<String>, attributes: Value) -> Result<Self, AgentError> {
        if name.trim().is_empty() {
            return Err(AgentError::InvalidRequest(
                "observability event name is required".to_owned(),
            ));
        }
        Ok(Self {
            event_id: uuid::Uuid::new_v4().to_string(),
            occurred_at: Utc::now(),
            run_id,
            name: name.to_owned(),
            attributes,
        })
    }
}

pub trait ObservabilitySink: Send + Sync {
    fn record(&self, event: ObservabilityEvent) -> Result<(), AgentError>;
}

#[derive(Default)]
pub struct NoopObservabilitySink;

impl ObservabilitySink for NoopObservabilitySink {
    fn record(&self, _event: ObservabilityEvent) -> Result<(), AgentError> {
        Ok(())
    }
}

#[derive(Default)]
pub struct TracingObservabilitySink;

impl ObservabilitySink for TracingObservabilitySink {
    fn record(&self, event: ObservabilityEvent) -> Result<(), AgentError> {
        tracing::info!(
            event_id = %event.event_id,
            run_id = event.run_id.as_deref().unwrap_or(""),
            name = %event.name,
            attributes = %event.attributes,
            "agent.observability"
        );
        Ok(())
    }
}

#[derive(Default)]
pub struct InMemoryObservabilitySink {
    events: Mutex<Vec<ObservabilityEvent>>,
}

impl InMemoryObservabilitySink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn events(&self) -> Vec<ObservabilityEvent> {
        self.events.lock().unwrap().clone()
    }
}

impl ObservabilitySink for InMemoryObservabilitySink {
    fn record(&self, event: ObservabilityEvent) -> Result<(), AgentError> {
        self.events.lock().unwrap().push(event);
        Ok(())
    }
}

pub struct JsonlObservabilitySink {
    path: std::path::PathBuf,
    lock: Mutex<()>,
}

impl JsonlObservabilitySink {
    pub fn new(path: impl Into<std::path::PathBuf>) -> Result<Self, AgentError> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        Ok(Self {
            path,
            lock: Mutex::new(()),
        })
    }
}

impl ObservabilitySink for JsonlObservabilitySink {
    fn record(&self, event: ObservabilityEvent) -> Result<(), AgentError> {
        let _guard = self.lock.lock().unwrap();
        let line = serde_json::to_string(&event)?;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        use std::io::Write;
        writeln!(file, "{line}")?;
        file.sync_all()?;
        Ok(())
    }
}
