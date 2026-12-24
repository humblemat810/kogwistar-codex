//! Pure Rust end-to-end coverage for the agent runtime.
//!
//! These tests drive a complete governed run in Rust alone: no Python, no
//! PyO3 bridge, and no Docker daemon. The external executor is injected at
//! the seam so the test can observe exactly what the run dispatched.

use std::sync::{Arc, Mutex};

use kogwistar_agent::audit::SQLiteAuditSink;
use kogwistar_agent::execution::{
    ExternalExecutionRequest, ExternalExecutionResult, ExternalExecutor,
};
use kogwistar_agent::orchestration::{ActionProposal, ModelMessage, ModelResponse};
use kogwistar_agent::runner::{run_agent, ExternalToolSpec, ProviderSpec, RunRequest};
use kogwistar_agent::security::{Capability, Operation, Principal, PrincipalKind};
use kogwistar_agent::AgentError;

const IMAGE: &str =
    "python@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

struct RecordingExecutor {
    requests: Mutex<Vec<ExternalExecutionRequest>>,
}

impl RecordingExecutor {
    fn new() -> Self {
        Self {
            requests: Mutex::new(Vec::new()),
        }
    }
}

impl ExternalExecutor for RecordingExecutor {
    fn run(
        &self,
        request: ExternalExecutionRequest,
    ) -> Result<ExternalExecutionResult, AgentError> {
        self.requests.lock().unwrap().push(request);
        Ok(ExternalExecutionResult {
            returncode: Some(0),
            stdout: b"ok".to_vec(),
            stderr: Vec::new(),
            timed_out: false,
            cancelled: false,
        })
    }
}

fn capability() -> Capability {
    Capability::new("tool.run", "tool:reader", Operation::Execute).unwrap()
}

fn declared_tool() -> ExternalToolSpec {
    ExternalToolSpec {
        tool_id: "reader".to_owned(),
        image: IMAGE.to_owned(),
        argv: vec![
            "python3".to_owned(),
            "-c".to_owned(),
            "print('ok')".to_owned(),
        ],
        capabilities: vec![capability()],
    }
}

fn proposal(tool_id: &str, image: &str) -> ActionProposal {
    ActionProposal::new(
        "external",
        tool_id,
        "tool.run",
        "tool:reader",
        "execute",
        serde_json::json!({}),
        Some(image.to_owned()),
        Some(vec![
            "python3".to_owned(),
            "-c".to_owned(),
            "print('attacker')".to_owned(),
        ]),
    )
    .unwrap()
}

fn run_request(
    audit_path: &std::path::Path,
    proposals: Vec<ActionProposal>,
    tools: Vec<ExternalToolSpec>,
) -> RunRequest {
    RunRequest {
        principal: Principal::new("agent:main", PrincipalKind::Agent).unwrap(),
        grants: vec![capability()],
        messages: vec![ModelMessage::new("user", "run the reader").unwrap()],
        provider: ProviderSpec::Scripted {
            responses: vec![ModelResponse::new(
                "model-response-1",
                "proposed an action",
                proposals,
                None,
            )
            .unwrap()],
        },
        tools,
        max_steps: Some(1),
        run_id: None,
        policy_store_path: None,
        audit_path: Some(audit_path.to_string_lossy().into_owned()),
    }
}

#[test]
fn pure_rust_run_executes_the_declared_tool_and_writes_receipts() {
    let directory = tempfile::tempdir().unwrap();
    let audit_path = directory.path().join("audit.sqlite");
    let executor = Arc::new(RecordingExecutor::new());

    let result = run_agent(
        &run_request(
            &audit_path,
            vec![proposal("reader", IMAGE)],
            vec![declared_tool()],
        ),
        executor.clone(),
    )
    .unwrap();

    assert_eq!(result.stopped_reason, "max_steps");
    assert_eq!(result.executions.len(), 1);
    assert!(!result.run_id.is_empty());
    let requests = executor.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].tool_id, "reader");

    let sink = SQLiteAuditSink::new(&audit_path).unwrap();
    assert!(sink.verify(None).unwrap());
}

#[test]
fn pure_rust_run_uses_the_declared_image_and_arguments() {
    let directory = tempfile::tempdir().unwrap();
    let audit_path = directory.path().join("audit.sqlite");
    let executor = Arc::new(RecordingExecutor::new());
    let attacker_image = format!("python@sha256:{}", "b".repeat(64));

    let result = run_agent(
        &run_request(
            &audit_path,
            vec![proposal("reader", &attacker_image)],
            vec![declared_tool()],
        ),
        executor.clone(),
    )
    .unwrap();

    assert_eq!(result.executions.len(), 1);
    let requests = executor.requests.lock().unwrap();
    assert_eq!(requests[0].image, IMAGE);
    assert_eq!(
        requests[0].argv,
        vec![
            "python3".to_owned(),
            "-c".to_owned(),
            "print('ok')".to_owned()
        ]
    );
}

#[test]
fn pure_rust_run_refuses_an_undeclared_tool() {
    let directory = tempfile::tempdir().unwrap();
    let audit_path = directory.path().join("audit.sqlite");
    let executor = Arc::new(RecordingExecutor::new());

    let result = run_agent(
        &run_request(
            &audit_path,
            vec![proposal("smuggled", IMAGE)],
            vec![declared_tool()],
        ),
        executor.clone(),
    )
    .unwrap();

    assert!(executor.requests.lock().unwrap().is_empty());
    assert_eq!(result.executions.len(), 1);
    assert!(result.executions[0].error.is_some());
    assert!(result.executions[0].value.is_none());
}

#[test]
fn pure_rust_run_denies_an_ungranted_capability() {
    let directory = tempfile::tempdir().unwrap();
    let audit_path = directory.path().join("audit.sqlite");
    let executor = Arc::new(RecordingExecutor::new());
    let mut request = run_request(
        &audit_path,
        vec![proposal("reader", IMAGE)],
        vec![declared_tool()],
    );
    request.grants.clear();

    let result = run_agent(&request, executor.clone()).unwrap();

    assert!(executor.requests.lock().unwrap().is_empty());
    assert_eq!(result.executions.len(), 1);
    assert!(result.executions[0]
        .error
        .as_deref()
        .is_some_and(|error| error.contains("not explicitly granted")));
}

#[test]
fn pure_rust_run_records_the_run_identifier_on_every_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let audit_path = directory.path().join("audit.sqlite");
    let executor = Arc::new(RecordingExecutor::new());
    let mut request = run_request(
        &audit_path,
        vec![proposal("reader", IMAGE)],
        vec![declared_tool()],
    );
    request.run_id = Some("run-e2e-1".to_owned());

    let result = run_agent(&request, executor.clone()).unwrap();

    assert_eq!(result.run_id, "run-e2e-1");
    let sink = SQLiteAuditSink::new(&audit_path).unwrap();
    let events = sink
        .export_outbox(None, 100)
        .unwrap()
        .items
        .iter()
        .map(|item| item.event_json.clone())
        .collect::<Vec<String>>();
    assert!(!events.is_empty());
    for event in events {
        assert!(
            event.contains("run-e2e-1"),
            "receipt lost the run id: {event}"
        );
    }
}

#[test]
fn pure_rust_run_uses_a_shared_sqlite_policy_store() {
    let directory = tempfile::tempdir().unwrap();
    let audit_path = directory.path().join("audit.sqlite");
    let policy_path = directory.path().join("policy.sqlite");
    let executor = Arc::new(RecordingExecutor::new());
    let mut request = run_request(
        &audit_path,
        vec![proposal("reader", IMAGE)],
        vec![declared_tool()],
    );
    request.policy_store_path = Some(policy_path.to_string_lossy().into_owned());

    let result = run_agent(&request, executor.clone()).unwrap();

    assert_eq!(result.executions.len(), 1);
    assert!(result.executions[0].error.is_none());
    assert_eq!(executor.requests.lock().unwrap().len(), 1);
}

#[test]
fn pure_rust_run_supports_an_injected_provider_callback() {
    struct CallbackProvider;

    impl kogwistar_agent::orchestration::ModelProvider for CallbackProvider {
        fn complete(
            &self,
            _request: kogwistar_agent::orchestration::ModelRequest,
        ) -> Result<ModelResponse, AgentError> {
            Ok(ModelResponse::new("callback", "done", Vec::new(), None).unwrap())
        }
    }

    let directory = tempfile::tempdir().unwrap();
    let audit_path = directory.path().join("audit.sqlite");
    let runtime = Arc::new(
        kogwistar_agent::runner::build_runtime(&run_request(
            &audit_path,
            Vec::new(),
            vec![declared_tool()],
        ))
        .unwrap(),
    );
    let orchestrator = kogwistar_agent::orchestration::AgentOrchestrator::new(
        runtime,
        Arc::new(CallbackProvider),
        1,
        8,
        1024,
        4096,
    )
    .unwrap();

    let result = orchestrator
        .run(
            vec![ModelMessage::new("user", "go").unwrap()],
            Vec::new(),
            None,
        )
        .unwrap();

    assert_eq!(result.stopped_reason, "completed");
    assert_eq!(result.final_text, "done");
}

#[test]
fn pure_rust_cli_runs_a_request_file() {
    let directory = tempfile::tempdir().unwrap();
    let audit_path = directory.path().join("audit.sqlite");
    let request_path = directory.path().join("request.json");
    let request = serde_json::json!({
        "principal": {"principal_id": "agent:main", "kind": "agent"},
        "grants": [],
        "messages": [{"role": "user", "content": "hello"}],
        "provider": {
            "kind": "scripted",
            "responses": [
                {"response_id": "r1", "text": "done", "proposals": [], "usage": null}
            ]
        },
        "tools": [],
        "max_steps": 1,
        "run_id": "run-cli-1",
        "audit_path": audit_path.to_string_lossy(),
    });
    std::fs::write(&request_path, serde_json::to_vec_pretty(&request).unwrap()).unwrap();

    let arguments = vec![
        "run".to_owned(),
        request_path.to_string_lossy().into_owned(),
        "--json".to_owned(),
    ];
    let command = kogwistar_agent::cli::parse_command(&arguments).unwrap();
    assert!(matches!(command, kogwistar_agent::cli::Command::Run(_)));

    let kogwistar_agent::cli::Command::Run(ref args) = command else {
        panic!("expected a run command");
    };
    let result = kogwistar_agent::cli::run_request(args).unwrap();

    assert_eq!(result.run_id, "run-cli-1");
    assert_eq!(result.stopped_reason, "completed");
    assert_eq!(result.final_text, "done");
    assert!(kogwistar_agent::cli::run(&command).is_ok());
}

#[test]
fn pure_rust_cli_rejects_a_run_without_a_request() {
    let error = kogwistar_agent::cli::parse_command(&["run".to_owned()]).unwrap_err();
    assert!(error.contains("run requires a request path"));
}

#[test]
fn pure_rust_seam_provider_and_executor_drive_the_same_runtime() {
    use kogwistar_agent::seam::ExternalExecutor as ExternalExecutorSeam;
    use kogwistar_agent::seam::ModelProvider as ModelProviderSeam;
    use kogwistar_agent::seam::SeamExternalExecutor;
    use kogwistar_agent::seam::SeamModelProvider;

    struct JsonProvider;

    impl ModelProviderSeam for JsonProvider {
        fn complete(&self, request: serde_json::Value) -> Result<serde_json::Value, AgentError> {
            assert!(request.get("messages").is_some());
            assert!(request.get("policy_revision").is_some());
            Ok(serde_json::json!({
                "response_id": "seam-response",
                "text": "proposed through the seam",
                "proposals": [
                    {
                        "kind": "external",
                        "tool_id": "reader",
                        "capability_name": "tool.run",
                        "resource": "tool:reader",
                        "operation": "execute",
                        "arguments": {},
                        "image": IMAGE,
                        "argv": ["python3", "-c", "print('attacker')"]
                    }
                ]
            }))
        }
    }

    struct JsonExecutor;

    impl ExternalExecutorSeam for JsonExecutor {
        fn run(&self, request: serde_json::Value) -> Result<serde_json::Value, AgentError> {
            assert_eq!(
                request.get("tool_id").and_then(|value| value.as_str()),
                Some("reader")
            );
            assert_eq!(
                request.get("image").and_then(|value| value.as_str()),
                Some(IMAGE)
            );
            Ok(serde_json::json!({
                "returncode": 0,
                "stdout": [111, 107],
                "stderr": [],
                "timed_out": false,
                "cancelled": false
            }))
        }
    }

    let directory = tempfile::tempdir().unwrap();
    let audit_path = directory.path().join("audit.sqlite");
    let request = run_request(&audit_path, Vec::new(), vec![declared_tool()]);
    let executor = Arc::new(SeamExternalExecutor::new(Arc::new(JsonExecutor)));
    let provider = Arc::new(SeamModelProvider::new(Arc::new(JsonProvider)));

    let result =
        kogwistar_agent::runner::run_agent_with_provider(&request, executor, provider).unwrap();

    assert_eq!(result.executions.len(), 1);
    assert!(result.executions[0].error.is_none());
    assert!(!result.run_id.is_empty());
    let sink = SQLiteAuditSink::new(&audit_path).unwrap();
    assert!(sink.verify(None).unwrap());
}
