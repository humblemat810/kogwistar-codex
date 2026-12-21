//! External execution boundary contracts and hardened Docker invocation.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::admission::ImageAdmission;
use crate::AgentError;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ExternalExecutionRequest {
    pub tool_id: String,
    pub image: String,
    pub argv: Vec<String>,
    pub environment: BTreeMap<String, String>,
    pub stdin: Option<Vec<u8>>,
    pub execution_id: String,
}

impl ExternalExecutionRequest {
    pub fn new(
        tool_id: &str,
        image: &str,
        argv: Vec<String>,
        environment: BTreeMap<String, String>,
        stdin: Option<Vec<u8>>,
        execution_id: Option<String>,
    ) -> Result<Self, AgentError> {
        let tool_id = crate::security::required(tool_id, "tool_id")?;
        if !crate::security::is_pinned_image(image) {
            return Err(AgentError::InvalidRequest(
                "external images must be pinned by a valid SHA-256 digest".to_owned(),
            ));
        }
        if argv
            .iter()
            .any(|argument| argument.is_empty() || argument.contains('\0'))
        {
            return Err(AgentError::InvalidRequest(
                "external arguments must be non-empty and NUL-free".to_owned(),
            ));
        }
        for (key, value) in &environment {
            if !is_valid_environment_key(key) || value.contains('\0') {
                return Err(AgentError::InvalidRequest(
                    "invalid or duplicate external environment entry".to_owned(),
                ));
            }
        }
        Ok(Self {
            tool_id,
            image: image.to_owned(),
            argv,
            environment,
            stdin,
            execution_id: execution_id.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string()),
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ExternalExecutionResult {
    pub returncode: Option<i32>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub timed_out: bool,
    #[serde(default)]
    pub cancelled: bool,
}

pub trait ExternalExecutor: Send + Sync {
    fn run(&self, request: ExternalExecutionRequest)
        -> Result<ExternalExecutionResult, AgentError>;

    /// Abort the live execution that owns `execution_id`.
    ///
    /// Executors that cannot abort an operation keep the default no-op.
    fn cancel(&self, _execution_id: &str) -> Result<(), AgentError> {
        Ok(())
    }
}

#[derive(Clone)]
struct LiveExecution {
    child: Arc<Mutex<std::process::Child>>,
    cancelled: Arc<AtomicBool>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct DockerPolicy {
    pub timeout_seconds: f64,
    pub memory: String,
    pub cpus: String,
    pub pids_limit: u32,
    pub user: String,
    pub max_output_bytes: usize,
    pub max_input_bytes: usize,
}

impl Default for DockerPolicy {
    fn default() -> Self {
        Self {
            timeout_seconds: 30.0,
            memory: "512m".to_owned(),
            cpus: "1.0".to_owned(),
            pids_limit: 128,
            user: "65532:65532".to_owned(),
            max_output_bytes: 1_048_576,
            max_input_bytes: 1_048_576,
        }
    }
}

impl DockerPolicy {
    pub fn validate(&self) -> Result<(), AgentError> {
        if self.timeout_seconds <= 0.0 {
            return Err(AgentError::InvalidRequest(
                "Docker resource limits must be positive".to_owned(),
            ));
        }
        if self.pids_limit == 0 || self.max_output_bytes == 0 || self.max_input_bytes == 0 {
            return Err(AgentError::InvalidRequest(
                "Docker resource limits must be positive".to_owned(),
            ));
        }
        if !self.timeout_seconds.is_finite() {
            return Err(AgentError::InvalidRequest(
                "Docker timeout must be finite".to_owned(),
            ));
        }
        if !is_docker_memory(&self.memory) {
            return Err(AgentError::InvalidRequest(
                "Docker memory must be a positive Docker size".to_owned(),
            ));
        }
        let cpus: f64 = self.cpus.parse().map_err(|_| {
            AgentError::InvalidRequest("Docker CPU limit must be positive".to_owned())
        })?;
        if !cpus.is_finite() || cpus <= 0.0 {
            return Err(AgentError::InvalidRequest(
                "Docker CPU limit must be positive".to_owned(),
            ));
        }
        if !is_non_root_user(&self.user) {
            return Err(AgentError::InvalidRequest(
                "Docker user must be a non-root numeric UID or UID:GID".to_owned(),
            ));
        }
        Ok(())
    }
}

pub struct DockerExecutor {
    pub policy: DockerPolicy,
    pub docker_command: String,
    pub docker_environment: BTreeMap<String, String>,
    pub image_admission: Option<Arc<ImageAdmission>>,
    pub require_image_admission: bool,
    live: Arc<Mutex<HashMap<String, LiveExecution>>>,
}

impl DockerExecutor {
    pub fn new(
        policy: DockerPolicy,
        docker_command: &str,
        docker_environment: Option<BTreeMap<String, String>>,
        image_admission: Option<Arc<ImageAdmission>>,
        require_image_admission: bool,
    ) -> Result<Self, AgentError> {
        policy.validate()?;
        let allowed = [
            "DOCKER_HOST",
            "DOCKER_CONTEXT",
            "DOCKER_TLS_VERIFY",
            "DOCKER_CERT_PATH",
            "PATH",
            "SystemRoot",
            "HOME",
            "USERPROFILE",
            "TEMP",
            "TMP",
        ];
        let source = docker_environment.unwrap_or_else(|| std::env::vars().collect());
        let docker_environment = source
            .into_iter()
            .filter(|(key, _)| allowed.contains(&key.as_str()))
            .collect();
        Ok(Self {
            policy,
            docker_command: docker_command.to_owned(),
            docker_environment,
            image_admission,
            require_image_admission,
            live: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Abort one live execution by killing its container process.
    pub fn cancel(&self, execution_id: &str) -> Result<(), AgentError> {
        let live = {
            let registry = self.live.lock().unwrap();
            registry.get(execution_id).cloned()
        };
        let Some(live) = live else {
            return Ok(());
        };
        live.cancelled.store(true, Ordering::SeqCst);
        if let Ok(mut child) = live.child.lock() {
            let _ = child.kill();
        }
        Ok(())
    }

    fn container_name(&self, request: &ExternalExecutionRequest) -> String {
        let suffix = format!("{:x}", Sha256::digest(request.execution_id.as_bytes()))
            .chars()
            .take(20)
            .collect::<String>();
        format!("kogwistar-agent-{suffix}")
    }

    pub fn command(&self, request: &ExternalExecutionRequest) -> Result<Vec<String>, AgentError> {
        if self.require_image_admission && self.image_admission.is_none() {
            return Err(AgentError::InvalidRequest(
                "external image admission is required".to_owned(),
            ));
        }
        if let Some(admission) = self.image_admission.as_ref() {
            if !admission.is_admitted(&request.image, Some(&request.tool_id)) {
                return Err(AgentError::InvalidRequest(
                    "external image is not admitted".to_owned(),
                ));
            }
        }
        let mut command = vec![
            self.docker_command.clone(),
            "run".to_owned(),
            "--rm".to_owned(),
            "--init".to_owned(),
            "--network".to_owned(),
            "none".to_owned(),
            "--log-driver".to_owned(),
            "none".to_owned(),
            "--read-only".to_owned(),
            "--cap-drop".to_owned(),
            "ALL".to_owned(),
            "--security-opt".to_owned(),
            "no-new-privileges:true".to_owned(),
            "--pids-limit".to_owned(),
            self.policy.pids_limit.to_string(),
            "--memory".to_owned(),
            self.policy.memory.clone(),
            "--cpus".to_owned(),
            self.policy.cpus.clone(),
            "--user".to_owned(),
            self.policy.user.clone(),
            "--name".to_owned(),
            self.container_name(request),
            "--tmpfs".to_owned(),
            "/tmp:rw,noexec,nosuid,nodev".to_owned(),
        ];
        for (key, value) in &request.environment {
            command.push("--env".to_owned());
            command.push(format!("{key}={value}"));
        }
        command.push(request.image.clone());
        command.extend(request.argv.iter().cloned());
        Ok(command)
    }
}

impl ExternalExecutor for DockerExecutor {
    fn run(
        &self,
        request: ExternalExecutionRequest,
    ) -> Result<ExternalExecutionResult, AgentError> {
        if let Some(stdin) = request.stdin.as_ref() {
            if stdin.len() > self.policy.max_input_bytes {
                return Err(AgentError::InvalidRequest(
                    "external stdin exceeds the configured input limit".to_owned(),
                ));
            }
        }
        let command = self.command(&request)?;
        let mut process = Command::new(&command[0])
            .args(&command[1..])
            .stdin(if request.stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env_clear()
            .envs(self.docker_environment.clone())
            .spawn()?;
        let mut stdout_reader = process.stdout.take();
        let mut stderr_reader = process.stderr.take();
        let mut stdin_writer = if request.stdin.is_some() {
            process.stdin.take()
        } else {
            None
        };
        let output_limit = self.policy.max_output_bytes;
        let stdout_handle =
            std::thread::spawn(move || read_limited(&mut stdout_reader, output_limit));
        let stderr_handle =
            std::thread::spawn(move || read_limited(&mut stderr_reader, output_limit));
        let stdin_handle = stdin_writer.take().map(|mut writer| {
            let data = request.stdin.clone().unwrap_or_default();
            std::thread::spawn(move || {
                let _ = std::io::Write::write_all(&mut writer, &data);
            })
        });
        let deadline = Instant::now() + Duration::from_secs_f64(self.policy.timeout_seconds);
        let mut timed_out = false;
        let child = Arc::new(Mutex::new(process));
        let cancelled = Arc::new(AtomicBool::new(false));
        {
            let mut registry = self.live.lock().unwrap();
            registry.insert(
                request.execution_id.clone(),
                LiveExecution {
                    child: child.clone(),
                    cancelled: cancelled.clone(),
                },
            );
        }
        loop {
            let exited = {
                let mut guard = child.lock().unwrap();
                guard.try_wait()?.is_some()
            };
            if exited {
                break;
            }
            if Instant::now() >= deadline {
                timed_out = true;
                let mut guard = child.lock().unwrap();
                let _ = guard.kill();
                let _ = guard.wait();
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        {
            let mut registry = self.live.lock().unwrap();
            registry.remove(&request.execution_id);
        }
        if timed_out {
            let name = self.container_name(&request);
            let _ = Command::new(&self.docker_command)
                .args(["rm", "-f", &name])
                .envs(self.docker_environment.clone())
                .output();
        }
        let stdout = stdout_handle.join().unwrap_or_default();
        let stderr = stderr_handle.join().unwrap_or_default();
        if let Some(writer) = stdin_handle {
            let _ = writer.join();
        }
        let status = {
            let mut guard = child.lock().unwrap();
            guard.wait()?
        };
        Ok(ExternalExecutionResult {
            returncode: if timed_out { None } else { status.code() },
            stdout,
            stderr,
            timed_out,
            cancelled: cancelled.load(Ordering::SeqCst),
        })
    }

    fn cancel(&self, execution_id: &str) -> Result<(), AgentError> {
        DockerExecutor::cancel(self, execution_id)
    }
}

fn read_limited(stream: &mut Option<impl Read>, limit: usize) -> Vec<u8> {
    let Some(stream) = stream.as_mut() else {
        return Vec::new();
    };
    let mut output = Vec::new();
    let mut buffer = [0u8; 64 * 1024];
    while output.len() < limit {
        let read = match stream.read(&mut buffer) {
            Ok(0) | Err(_) => break,
            Ok(read) => read,
        };
        let remaining = limit.saturating_sub(output.len());
        output.extend_from_slice(&buffer[..read.min(remaining)]);
        if read < buffer.len() {
            break;
        }
    }
    output
}

fn is_valid_environment_key(key: &str) -> bool {
    !key.is_empty()
        && key
            .bytes()
            .next()
            .is_some_and(|byte| byte == b'_' || byte.is_ascii_alphabetic())
        && key
            .bytes()
            .all(|byte| byte == b'_' || byte.is_ascii_alphanumeric())
}

fn is_docker_memory(value: &str) -> bool {
    value
        .strip_suffix(|suffix| {
            matches!(
                suffix,
                'b' | 'B' | 'k' | 'K' | 'm' | 'M' | 'g' | 'G' | 't' | 'T' | 'p' | 'P'
            )
        })
        .unwrap_or(value)
        .bytes()
        .all(|byte| byte.is_ascii_digit())
        && value
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_digit())
        && value.bytes().next() != Some(b'0')
}

fn is_non_root_user(value: &str) -> bool {
    let mut parts = value.split(':');
    let uid = parts.next().unwrap_or("");
    let gid = parts.next();
    if parts.next().is_some() {
        return false;
    }
    let uid_valid = !uid.is_empty()
        && uid.bytes().all(|byte| byte.is_ascii_digit())
        && uid.bytes().next().is_some_and(|byte| byte != b'0');
    let gid_valid = match gid {
        None => true,
        Some(gid) => {
            !gid.is_empty()
                && gid.bytes().all(|byte| byte.is_ascii_digit())
                && gid.bytes().next().is_some_and(|byte| byte != b'0')
        }
    };
    uid_valid && gid_valid
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_limited_enforces_configured_output_limit() {
        let mut stream = Some(std::io::Cursor::new(vec![7u8; 16]));
        assert_eq!(read_limited(&mut stream, 8), vec![7; 8]);
    }

    #[test]
    fn docker_policy_rejects_nonfinite_timeout() {
        let policy = DockerPolicy {
            timeout_seconds: f64::NAN,
            ..DockerPolicy::default()
        };
        let error = policy.validate().unwrap_err();
        assert!(error.to_string().contains("Docker timeout must be finite"));
    }

    #[test]
    fn external_request_requires_lowercase_pinned_digest() {
        let error = ExternalExecutionRequest::new(
            "tool",
            "registry.example/app@sha256:"
                .to_owned()
                .to_uppercase()
                .as_str(),
            Vec::new(),
            BTreeMap::new(),
            None,
            Some("execution".to_owned()),
        )
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("pinned by a valid SHA-256 digest"));
    }
}
