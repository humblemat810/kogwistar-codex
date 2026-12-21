#[cfg(feature = "sqlite")]
use crate::audit::SQLiteAuditSink;
use crate::execution::DockerExecutor;
use crate::execution::DockerPolicy;
use crate::orchestration::AgentRunResult;
use crate::review;
use crate::runner::{run_agent, RunRequest};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct AuditVerifyArgs {
    pub path: String,
    pub expected_head: Option<String>,
    pub json: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SecurityReviewArgs {
    pub root: String,
    pub json: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RunArgs {
    pub request: String,
    pub json: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Command {
    AuditVerify(AuditVerifyArgs),
    SecurityReview(SecurityReviewArgs),
    Run(RunArgs),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuditVerifyState {
    pub path: String,
    pub valid: bool,
    pub head_digest: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SecurityReviewState {
    pub root: String,
    pub passed: bool,
    pub findings: Vec<review::ReviewFinding>,
}

pub fn parse_command(arguments: &[String]) -> Result<Command, String> {
    let Some(command) = arguments.first() else {
        return Err("usage: kogwistar-agent <audit verify|run|security-review>".to_owned());
    };
    match command.as_str() {
        "audit" => match arguments.get(1).map(String::as_str) {
            Some("verify") => parse_audit_verify(&arguments[2..]).map(Command::AuditVerify),
            Some(action) => Err(format!("unknown audit command: {action}")),
            None => Err("audit requires a command".to_owned()),
        },
        "security-review" => parse_security_review(&arguments[1..]).map(Command::SecurityReview),
        "run" => parse_run(&arguments[1..]).map(Command::Run),
        _ => Err(format!("unknown command: {command}")),
    }
}

fn parse_run(arguments: &[String]) -> Result<RunArgs, String> {
    let mut request = None;
    let mut json = false;
    for argument in arguments {
        match argument.as_str() {
            "--json" => json = true,
            _ if argument.starts_with('-') => return Err(format!("unknown option: {argument}")),
            _ if request.is_none() => request = Some(argument.clone()),
            _ => return Err(format!("unexpected argument: {argument}")),
        }
    }
    Ok(RunArgs {
        request: request.ok_or("run requires a request path")?,
        json,
    })
}

fn parse_audit_verify(arguments: &[String]) -> Result<AuditVerifyArgs, String> {
    let mut path = None;
    let mut expected_head = None;
    let mut json = false;
    let mut index = 0;
    while index < arguments.len() {
        let argument = &arguments[index];
        match argument.as_str() {
            "--json" => json = true,
            "--expected-head" => {
                let Some(value) = arguments.get(index + 1) else {
                    return Err("--expected-head requires a value".to_owned());
                };
                expected_head = Some(value.clone());
                index += 1;
            }
            _ if argument.starts_with("--expected-head=") => {
                expected_head = Some(argument.split_once('=').unwrap_or_default().1.to_owned());
            }
            _ if argument.starts_with('-') => return Err(format!("unknown option: {argument}")),
            _ if path.is_none() => path = Some(argument.clone()),
            _ => return Err(format!("unexpected argument: {argument}")),
        }
        index += 1;
    }
    Ok(AuditVerifyArgs {
        path: path.ok_or("audit verify requires a path")?,
        expected_head,
        json,
    })
}

fn parse_security_review(arguments: &[String]) -> Result<SecurityReviewArgs, String> {
    let mut root = ".".to_owned();
    let mut json = false;
    for argument in arguments {
        match argument.as_str() {
            "--json" => json = true,
            _ if argument.starts_with('-') => return Err(format!("unknown option: {argument}")),
            _ if root == "." => root = argument.clone(),
            _ => return Err(format!("unexpected argument: {argument}")),
        }
    }
    Ok(SecurityReviewArgs { root, json })
}

#[cfg(feature = "sqlite")]
pub fn audit_verify(args: &AuditVerifyArgs) -> Result<AuditVerifyState, crate::AgentError> {
    if !Path::new(&args.path).is_file() {
        return Ok(AuditVerifyState {
            path: args.path.clone(),
            valid: false,
            head_digest: None,
        });
    }
    let sink = SQLiteAuditSink::new(&args.path)?;
    let valid = sink.verify(args.expected_head.as_deref())?;
    let head_digest = sink.head_digest()?;
    Ok(AuditVerifyState {
        path: args.path.clone(),
        valid,
        head_digest,
    })
}

#[cfg(not(feature = "sqlite"))]
pub fn audit_verify(args: &AuditVerifyArgs) -> Result<AuditVerifyState, crate::AgentError> {
    Ok(AuditVerifyState {
        path: args.path.clone(),
        valid: false,
        head_digest: None,
    })
}

pub fn security_review(
    args: &SecurityReviewArgs,
) -> Result<SecurityReviewState, crate::AgentError> {
    let findings = review::run_static_review(&args.root)?;
    let passed = review::static_review_passes(&findings);
    let root = std::path::absolute(&args.root)?.display().to_string();
    Ok(SecurityReviewState {
        root,
        passed,
        findings,
    })
}

/// Execute one complete governed request without Python.
pub fn run_request(args: &RunArgs) -> Result<AgentRunResult, crate::AgentError> {
    let payload = std::fs::read_to_string(&args.request)?;
    let request: RunRequest = serde_json::from_str(&payload)?;
    let executor = Arc::new(DockerExecutor::new(
        DockerPolicy::default(),
        "docker",
        None,
        None,
        false,
    )?);
    run_agent(&request, executor)
}

pub fn run(command: &Command) -> Result<i32, crate::AgentError> {
    match command {
        Command::AuditVerify(args) => {
            let state = audit_verify(args)?;
            if state.valid {
                if args.json {
                    println!(
                        "{}",
                        json!({
                            "head_digest": state.head_digest,
                            "path": state.path,
                            "valid": state.valid,
                        })
                    );
                } else {
                    println!("valid: {}", state.path);
                    println!(
                        "head_digest: {}",
                        state.head_digest.as_deref().unwrap_or("<empty>")
                    );
                }
                return Ok(0);
            }
            if args.json {
                println!(
                    "{}",
                    json!({
                        "head_digest": null,
                        "path": state.path,
                        "valid": false,
                    })
                );
            } else {
                println!("INVALID: audit file does not exist: {}", state.path);
            }
            Ok(1)
        }
        Command::SecurityReview(args) => {
            let state = security_review(args)?;
            if args.json {
                println!(
                    "{}",
                    json!({
                        "findings": review::finding_records(&state.findings),
                        "passed": state.passed,
                        "root": state.root,
                    })
                );
            } else {
                for finding in &state.findings {
                    println!(
                        "{}: {} ({})",
                        if finding.passed { "PASS" } else { "FAIL" },
                        finding.check,
                        finding.evidence
                    );
                }
                println!(
                    "security review: {}",
                    if state.passed { "pass" } else { "FAIL" }
                );
            }
            Ok(if state.passed { 0 } else { 1 })
        }
        Command::Run(args) => {
            let result = run_request(args)?;
            if args.json {
                println!("{}", serde_json::to_string(&result)?);
            } else {
                println!("run_id: {}", result.run_id);
                println!("stopped_reason: {}", result.stopped_reason);
                println!("executions: {}", result.executions.len());
            }
            Ok(0)
        }
    }
}
