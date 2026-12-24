use std::sync::Arc;

use kogwistar_agent::admission::TrustedToolRegistry;
use kogwistar_agent::control::{ControlItem, ControlPolicy, ControlQueue, MemoryControlQueue};
use kogwistar_agent::observability::{
    InMemoryObservabilitySink, JsonlObservabilitySink, ObservabilitySink,
};
use kogwistar_agent::orchestration::{
    AgentOrchestrator, ModelMessage, ModelProvider, ModelResponse,
};
use kogwistar_agent::policy_store::{MemoryPolicyStore, PolicyBroker};
use kogwistar_agent::runtime::AgentRuntime;
use kogwistar_agent::security::{Principal, PrincipalKind};
use kogwistar_agent::AgentError;

struct NoProposalProvider;

impl ModelProvider for NoProposalProvider {
    fn complete(
        &self,
        _request: kogwistar_agent::orchestration::ModelRequest,
    ) -> Result<ModelResponse, AgentError> {
        ModelResponse::new("response-1", "done", Vec::new(), None)
    }
}

fn runtime(observability: Arc<dyn ObservabilitySink>) -> AgentRuntime {
    let principal = Principal::new("agent:observability", PrincipalKind::Agent).unwrap();
    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
    broker.grant(
        &principal,
        &[kogwistar_agent::security::Capability::new(
            "tool.run",
            "tool:reader",
            kogwistar_agent::security::Operation::Execute,
        )
        .unwrap()],
    );
    AgentRuntime {
        principal,
        policy: broker,
        tools: Arc::new(TrustedToolRegistry::new()),
        audit: Arc::new(kogwistar_agent::audit::InMemoryAuditSink::new()),
        observability,
        credentials: None,
        initiator: None,
        require_external_delegation: false,
    }
}

fn control_item(run_id: &str) -> ControlItem {
    ControlItem::new(
        "control-1",
        run_id,
        "human",
        ControlPolicy::Queue,
        "focus on the failing test",
        "human:input",
        None,
        "2026-01-01T00:00:00Z",
    )
    .unwrap()
}

#[test]
fn run_model_and_control_lifecycle_events_are_emitted() {
    let observability = Arc::new(InMemoryObservabilitySink::new());
    let queue = Arc::new(MemoryControlQueue::new());
    let run_id = "run-observability-1";
    queue.submit(&control_item(run_id)).unwrap();
    let orchestrator = AgentOrchestrator::new(
        Arc::new(runtime(observability.clone())),
        Arc::new(NoProposalProvider),
        1,
        16,
        16_384,
        1_048_576,
    )
    .unwrap();

    let result = orchestrator
        .run_governed(
            vec![ModelMessage::new("user", "go").unwrap()],
            Vec::new(),
            None,
            Some(run_id),
            None,
            Some(queue.as_ref()),
            None,
        )
        .unwrap();

    assert_eq!(result.run_id, run_id);
    assert_eq!(result.stopped_reason, "completed");
    let events = observability.events();
    let names = events
        .iter()
        .map(|event| event.name.as_str())
        .collect::<Vec<_>>();
    for expected in [
        "run.started",
        "control.claimed",
        "control.completed",
        "model.request",
        "model.response",
        "run.finished",
    ] {
        assert!(
            names.contains(&expected),
            "missing {expected}; events={names:?}"
        );
    }
}

#[test]
fn lifecycle_events_persist_to_jsonl_observability_sink() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("observability.jsonl");
    let observability = Arc::new(JsonlObservabilitySink::new(&path).unwrap());
    let orchestrator = AgentOrchestrator::new(
        Arc::new(runtime(observability)),
        Arc::new(NoProposalProvider),
        1,
        16,
        16_384,
        1_048_576,
    )
    .unwrap();

    orchestrator
        .run(
            vec![ModelMessage::new("user", "go").unwrap()],
            Vec::new(),
            None,
        )
        .unwrap();

    let content = std::fs::read_to_string(path).unwrap();
    let names = content
        .lines()
        .map(|line| {
            let value: serde_json::Value = serde_json::from_str(line).unwrap();
            value["name"].as_str().unwrap().to_owned()
        })
        .collect::<Vec<_>>();
    assert!(names.contains(&"run.started".to_owned()));
    assert!(names.contains(&"model.request".to_owned()));
    assert!(names.contains(&"model.response".to_owned()));
    assert!(names.contains(&"run.finished".to_owned()));
}
