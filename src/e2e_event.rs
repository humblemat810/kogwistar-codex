//! Machine-readable JSONL events for the provider-backed CODEX-08 E2E runner.
//!
//! The runner asserts on observable milestones (startup gate, rollout claims,
//! internal-thread lifecycle) without parsing tracing output, so every event
//! is one newline-delimited JSON object on stdout.

use serde_json::Value;

/// Emit one E2E observability event as a newline-delimited JSON line.
pub fn emit_e2e_event(event: Value) {
    println!("{event}");
}
