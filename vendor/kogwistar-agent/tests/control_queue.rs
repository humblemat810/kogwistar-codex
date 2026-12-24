//! Control queue, steer, and interruption-node semantics in the Rust mirror.

use std::sync::{Arc, Mutex};

use kogwistar_agent::admission::TrustedToolRegistry;
use kogwistar_agent::audit::InMemoryAuditSink;
use kogwistar_agent::control::{
    ControlItem, ControlPointSpec, ControlPolicy, ControlQueue, MemoryControlQueue,
    StoreControlQueue,
};
use kogwistar_agent::orchestration::{
    AgentOrchestrator, ModelMessage, ModelProvider, ModelRequest, ModelResponse,
};
use kogwistar_agent::policy_store::{MemoryPolicyStore, PolicyBroker};
use kogwistar_agent::runtime::AgentRuntime;
use kogwistar_agent::security::{Principal, PrincipalKind};
use kogwistar_agent::turns::{InMemoryTurnRecorder, InterruptionKind};
use kogwistar_agent::AgentError;

fn item(
    item_id: &str,
    run_id: &str,
    source: &str,
    policy: ControlPolicy,
    content: &str,
    source_queue: &str,
) -> ControlItem {
    ControlItem::new(
        item_id,
        run_id,
        source,
        policy,
        content,
        source_queue,
        Some("turn-0".to_owned()),
        "2026-01-01T00:00:00+00:00",
    )
    .unwrap()
}

struct ScriptedProvider {
    queue: Arc<MemoryControlQueue>,
    submits: Mutex<Vec<ControlItem>>,
    controls: Mutex<Vec<Option<ControlItem>>>,
    steer_aware: bool,
}

impl ScriptedProvider {
    fn new(queue: Arc<MemoryControlQueue>, steer_aware: bool) -> Self {
        Self {
            queue,
            submits: Mutex::new(Vec::new()),
            controls: Mutex::new(Vec::new()),
            steer_aware,
        }
    }
}

impl ModelProvider for ScriptedProvider {
    fn complete(&self, _request: ModelRequest) -> Result<ModelResponse, AgentError> {
        let pending: Vec<ControlItem> = self.submits.lock().unwrap().drain(..).collect();
        for item in pending {
            self.queue.submit(&item).unwrap();
        }
        Ok(ModelResponse::new("response-1", "working", Vec::new(), None).unwrap())
    }

    fn accepts_control(&self) -> bool {
        self.steer_aware
    }

    fn complete_with_control(
        &self,
        request: ModelRequest,
        control: Option<&ControlItem>,
    ) -> Result<ModelResponse, AgentError> {
        self.controls.lock().unwrap().push(control.cloned());
        self.complete(request)
    }
}

fn orchestrator(provider: Arc<dyn ModelProvider>) -> Result<AgentOrchestrator, AgentError> {
    let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new()))?;
    let runtime = AgentRuntime {
        principal: Principal::new("agent:control", PrincipalKind::Agent).unwrap(),
        policy: broker,
        tools: Arc::new(TrustedToolRegistry::new()),
        audit: Arc::new(InMemoryAuditSink::new()),
        observability: Arc::new(kogwistar_agent::observability::NoopObservabilitySink),
        credentials: None,
        initiator: None,
        require_external_delegation: false,
    };
    AgentOrchestrator::new(Arc::new(runtime), provider, 2, 32, 16_384, 1_048_576)
}

fn messages() -> Vec<ModelMessage> {
    vec![ModelMessage {
        role: "user".to_owned(),
        content: "start".to_owned(),
    }]
}

#[test]
fn human_steer_without_the_seam_becomes_a_user_turn() {
    let queue = Arc::new(MemoryControlQueue::new());
    queue
        .submit(&item(
            "control-1",
            "run-1",
            "human",
            ControlPolicy::Steer,
            "focus on the failing test",
            "human:input",
        ))
        .unwrap();
    let turns = InMemoryTurnRecorder::new();
    let provider = Arc::new(ScriptedProvider::new(queue.clone(), false));
    let orchestrator = orchestrator(provider).unwrap();

    let result = orchestrator
        .run_governed(
            messages(),
            Vec::new(),
            None,
            Some("run-1"),
            None,
            Some(queue.as_ref()),
            Some(&turns),
        )
        .unwrap();

    assert_eq!(result.stopped_reason, "completed");
    let recorded = turns.turns();
    assert_eq!(recorded.len(), 2);
    assert_eq!(recorded[0].role, "user");
    assert_eq!(recorded[0].content, "focus on the failing test");
    assert_eq!(recorded[0].source_queue, "human:input");
    assert_eq!(recorded[0].source, "human");
    assert_eq!(recorded[1].role, "assistant");
}

#[test]
fn agent_queued_continuation_uses_a_different_projected_queue() {
    let queue = Arc::new(MemoryControlQueue::new());
    queue
        .submit(&item(
            "control-plan-1",
            "run-1",
            "agent",
            ControlPolicy::Queue,
            "now check the integration test",
            "agent:plan",
        ))
        .unwrap();
    let turns = InMemoryTurnRecorder::new();
    let provider = Arc::new(ScriptedProvider::new(queue.clone(), false));
    let orchestrator = orchestrator(provider).unwrap();

    orchestrator
        .run_governed(
            messages(),
            Vec::new(),
            None,
            Some("run-1"),
            None,
            Some(queue.as_ref()),
            Some(&turns),
        )
        .unwrap();

    let recorded = turns.turns();
    assert_eq!(recorded[0].role, "user");
    assert_eq!(recorded[0].source, "agent");
    assert_eq!(recorded[0].source_queue, "agent:plan");
    assert_eq!(recorded[0].content, "now check the integration test");
}

#[test]
fn steer_seam_applies_control_inside_the_turn() {
    let queue = Arc::new(MemoryControlQueue::new());
    queue
        .submit(&item(
            "control-1",
            "run-1",
            "human",
            ControlPolicy::Steer,
            "focus on the failing test",
            "human:input",
        ))
        .unwrap();
    let turns = InMemoryTurnRecorder::new();
    let provider = Arc::new(ScriptedProvider::new(queue.clone(), true));
    let orchestrator = orchestrator(provider.clone()).unwrap();

    orchestrator
        .run_governed(
            messages(),
            Vec::new(),
            None,
            Some("run-1"),
            None,
            Some(queue.as_ref()),
            Some(&turns),
        )
        .unwrap();

    let controls = provider.controls.lock().unwrap();
    assert!(controls[0].is_some());
    assert_eq!(
        controls[0].as_ref().unwrap().content,
        "focus on the failing test"
    );
    assert_eq!(turns.turns().len(), 2);
}

#[test]
fn a_user_speaking_mid_turn_interrupts_that_turn() {
    let queue = Arc::new(MemoryControlQueue::new());
    let provider = Arc::new(ScriptedProvider::new(queue.clone(), false));
    provider.submits.lock().unwrap().push(item(
        "control-1",
        "run-1",
        "human",
        ControlPolicy::Steer,
        "focus on the failing test",
        "human:input",
    ));
    let turns = InMemoryTurnRecorder::new();
    let orchestrator = orchestrator(provider).unwrap();

    let result = orchestrator
        .run_governed(
            messages(),
            Vec::new(),
            None,
            Some("run-1"),
            None,
            Some(queue.as_ref()),
            Some(&turns),
        )
        .unwrap();

    let recorded = turns.turns();
    let assistant: Vec<_> = recorded
        .iter()
        .filter(|turn| turn.role == "assistant")
        .collect();
    assert!(!assistant.is_empty());
    let interruption = assistant[0].interruption.as_ref().unwrap();
    assert_eq!(interruption.kind, InterruptionKind::Steer);
    assert!(assistant[0].interrupted);
    assert_eq!(result.stopped_reason, "completed");
}

#[test]
fn cancel_and_replace_interrupts_the_turn_and_stops_the_run() {
    let queue = Arc::new(MemoryControlQueue::new());
    let provider = Arc::new(ScriptedProvider::new(queue.clone(), false));
    provider.submits.lock().unwrap().push(item(
        "control-1",
        "run-1",
        "human",
        ControlPolicy::CancelAndReplace,
        "start over",
        "human:input",
    ));
    let turns = InMemoryTurnRecorder::new();
    let orchestrator = orchestrator(provider).unwrap();

    let result = orchestrator
        .run_governed(
            messages(),
            Vec::new(),
            None,
            Some("run-1"),
            None,
            Some(queue.as_ref()),
            Some(&turns),
        )
        .unwrap();

    assert_eq!(result.stopped_reason, "cancelled");
    let recorded = turns.turns();
    let assistant: Vec<_> = recorded
        .iter()
        .filter(|turn| turn.role == "assistant")
        .collect();
    let interruption = assistant[0].interruption.as_ref().unwrap();
    assert_eq!(interruption.kind, InterruptionKind::Cancel);
}

#[test]
fn control_items_are_claimed_fifo_per_run() {
    let queue = MemoryControlQueue::new();
    queue
        .submit(&item(
            "control-a",
            "run-1",
            "human",
            ControlPolicy::Steer,
            "a",
            "human:input",
        ))
        .unwrap();
    queue
        .submit(&item(
            "control-b",
            "run-1",
            "human",
            ControlPolicy::Steer,
            "b",
            "human:input",
        ))
        .unwrap();
    queue
        .submit(&item(
            "other-run",
            "run-2",
            "human",
            ControlPolicy::Steer,
            "c",
            "human:input",
        ))
        .unwrap();

    let claimed = queue.claim("run-1", "worker").unwrap();

    assert_eq!(claimed.unwrap().item_id, "control-a");
    let pending: Vec<String> = queue
        .pending("run-1")
        .unwrap()
        .iter()
        .map(|item| item.item_id.clone())
        .collect();
    assert_eq!(pending, vec!["control-b".to_owned()]);
}

#[test]
fn interrupted_turn_maps_to_a_core_compatible_conversation_node() {
    let turn = kogwistar_agent::turns::TurnRecord::new(
        "turn-7",
        "assistant",
        "partial answer",
        true,
        Some(
            kogwistar_agent::turns::Interruption::new(
                InterruptionKind::Steer,
                "user:alice",
                "2026-01-01T00:00:00+00:00",
                "user steered",
            )
            .unwrap(),
        ),
        "human",
        "human:input",
    )
    .unwrap();

    let fields = turn.to_conversation_node_fields();

    assert_eq!(fields["role"], "assistant");
    assert_eq!(fields["type"], "entity");
    assert_eq!(fields["metadata"]["kogwistar_agent_interrupted"], true);
    assert_eq!(
        fields["metadata"]["kogwistar_agent_interruption_kind"],
        "steer"
    );
}

#[test]
fn store_backed_control_queue_uses_core_lane_messaging() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let store = Arc::new(kogwistar_store_memory::InMemoryStore::new());
    let spec = ControlPointSpec {
        inbox_id: "agent-control".to_owned(),
        accepted_message_types: vec![
            "agent.steer".to_owned(),
            "agent.queue".to_owned(),
            "agent.cancel_and_replace".to_owned(),
        ],
        run_specific_inbox: true,
        ..ControlPointSpec::default()
    };
    let queue = StoreControlQueue::new(
        store,
        runtime.handle().clone(),
        spec,
        "default",
        "agent:main",
        "agent:control",
        "conversation-1",
    )
    .unwrap();

    let submitted = queue
        .submit(&item(
            "control-1",
            "run-1",
            "human",
            ControlPolicy::Steer,
            "focus on the failing test",
            "human:input",
        ))
        .unwrap();
    assert!(submitted.lane_message_id.is_some());

    let claimed = queue.claim("run-1", "worker").unwrap().unwrap();
    assert_eq!(claimed.item_id, "control-1");
    assert_eq!(claimed.source_queue, "human:input");
    assert!(claimed.claimed_by.is_some());

    queue.complete(&claimed, "applied").unwrap();
    assert!(queue.pending("run-1").unwrap().is_empty());
}
