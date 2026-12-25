//! Lightweight consolidation agent behind the `Phase2AgentRunner` seam.
//!
//! The vendor `spawn_consolidation_agent` starts a real internal Codex
//! thread (`SessionSource::Internal(MemoryConsolidation)`) through the
//! `ThreadManager`, loops it with lease heartbeats, and lets the agent edit
//! the memory workspace itself. This is the bounded library default from
//! ADR-002: one completion call over the selected stage-1 outputs, with the
//! consolidated artifacts written directly into the workspace root. The
//! vendor-faithful thread-spawning agent lands with the binary/E2E
//! milestone, and the periodic heartbeat loop is replaced by the single
//! ownership confirmation below because one bounded completion call cannot
//! outlive the worker lease window on its own.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use codex_core::{
    CodexThread, NewThread, StartIfIdleSubmission, StartThreadOptions, ThreadManager,
};
use codex_core_api::Config;
use codex_protocol::ThreadId;
use codex_protocol::protocol::{AgentStatus, InternalSessionSource, SessionSource, ThreadSource};
use codex_protocol::turn_input::{TurnInputRequest, TurnStartOptions};
use codex_protocol::user_input::UserInput;
use serde_json::json;

use crate::e2e_event::emit_e2e_event;
use crate::memory_completion::{
    MemoryCompletionClient, MemoryCompletionRequest, UnavailableMemoryCompletion,
};
use crate::memory_jobs::Stage1OutputRecord;
use crate::memory_phase2_worker::{Phase2AgentRunner, Phase2AgentStatus, Phase2Heartbeat};

const CONSOLIDATION_SYSTEM_PROMPT: &str = "You consolidate Codex memories from the \
selected stage-1 rollout summaries and raw memories. Respond with the consolidated \
memory text only; do not include analysis preamble.";

const EMPTY_MEMORY_BODY: &str = "No raw memories yet.";

/// Prompt contract for the vendor-faithful internal consolidation thread seam.
/// The implementation receives the memory root and renders the vendor prompt
/// with its own pinned template, avoiding a private vendor helper dependency.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsolidationThreadPrompt {
    pub memory_root: PathBuf,
}

/// Input for spawning one internal Codex consolidation thread.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InternalThreadSpawnRequest {
    pub prompt: ConsolidationThreadPrompt,
}

/// Result returned after the internal thread has been spawned and its initial
/// user input has been accepted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InternalThreadSpawnResult {
    pub thread_id: ThreadId,
}

/// Seam for the vendor-faithful binary path that spawns a real internal Codex
/// consolidation thread. Implementations own thread shutdown and removal.
#[async_trait]
pub trait InternalConsolidationThreadRuntime: Send + Sync {
    async fn spawn(&self, request: InternalThreadSpawnRequest)
    -> Result<InternalThreadSpawnResult>;

    /// Wait until the spawned internal thread has reached its terminal lifecycle state.
    async fn wait_until_terminated(&self, thread_id: ThreadId) -> Result<()>;
}

/// Contract describing the lifecycle mirrored from the pinned vendor helper.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InternalThreadCleanupContract {
    pub awaits_thread_termination: bool,
    pub shuts_down_before_remove: bool,
    pub shutdown_timeout_secs: u64,
}

/// Contract describing the source fields required for a memory-consolidation thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InternalThreadSourceContract;

impl InternalThreadSourceContract {
    pub fn matches(
        &self,
        session_source: SessionSource,
        thread_source: ThreadSource,
        turn_trigger: &str,
    ) -> bool {
        matches!(
            session_source,
            SessionSource::Internal(InternalSessionSource::MemoryConsolidation)
        ) && matches!(thread_source, ThreadSource::MemoryConsolidation)
            && turn_trigger == "memory_consolidation"
    }
}

/// Vendor-faithful `ThreadManager` implementation for internal Codex consolidation.
pub struct ThreadManagerInternalConsolidationThreadRuntime {
    thread_manager: Arc<ThreadManager>,
    config: Config,
    consolidation_prompt_root: PathBuf,
}

impl ThreadManagerInternalConsolidationThreadRuntime {
    pub const SOURCE_CONTRACT: InternalThreadSourceContract = InternalThreadSourceContract;
    pub const CLEANUP_CONTRACT: InternalThreadCleanupContract = InternalThreadCleanupContract {
        awaits_thread_termination: true,
        shuts_down_before_remove: true,
        shutdown_timeout_secs: 10,
    };

    pub fn new(thread_manager: Arc<ThreadManager>, config: Config, memory_root: &Path) -> Self {
        let memory_root = memory_root.to_path_buf();
        Self {
            thread_manager,
            config,
            consolidation_prompt_root: memory_root,
        }
    }

    pub fn consolidation_prompt(memory_root: &Path) -> String {
        codex_memories_write::build_consolidation_prompt(memory_root)
    }

    pub async fn spawn_and_wait(
        &self,
        request: InternalThreadSpawnRequest,
    ) -> Result<InternalThreadSpawnResult> {
        let result = self.spawn(request).await?;
        self.wait_until_terminated(result.thread_id).await?;
        Ok(result)
    }

    pub async fn shutdown(&self, thread_id: ThreadId, thread: &Arc<CodexThread>) -> Result<()> {
        tokio::time::timeout(
            Duration::from_secs(Self::CLEANUP_CONTRACT.shutdown_timeout_secs),
            thread.shutdown_and_wait(),
        )
        .await
        .map_err(|_| anyhow::anyhow!("memory consolidation agent {thread_id} shutdown timed out"))?
        .context("shut down memory consolidation agent")?;
        self.thread_manager.remove_thread(&thread_id).await;
        Ok(())
    }

    pub async fn wait_until_terminated(&self, thread_id: ThreadId) -> Result<()> {
        let thread = self
            .thread_manager
            .get_thread_with_extension::<()>(thread_id, |_| true)
            .await
            .map_err(|_| {
                anyhow::anyhow!("memory consolidation agent {thread_id} is not registered")
            })?;

        let mut status_poll_interval = tokio::time::interval(Duration::from_secs(1));
        status_poll_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let session_termination = thread.wait_until_terminated();
        tokio::pin!(session_termination);

        loop {
            let status = thread.agent_status().await;
            if is_final_agent_status(&status) {
                emit_e2e_event(json!({
                    "type": "kogwistar.internal_thread_terminated",
                    "thread_id": thread_id.to_string(),
                    "agent_status": format!("{status:?}"),
                }));
                if !matches!(status, AgentStatus::Completed(_)) {
                    anyhow::bail!("memory consolidation agent {thread_id} ended with {status:?}");
                }
                return Ok(());
            }

            tokio::select! {
                _ = &mut session_termination => {
                    let status = thread.agent_status().await;
                    emit_e2e_event(json!({
                        "type": "kogwistar.internal_thread_terminated",
                        "thread_id": thread_id.to_string(),
                        "agent_status": format!("{status:?}"),
                    }));
                    if !is_final_agent_status(&status) {
                        anyhow::bail!(
                            "memory consolidation agent {thread_id} exited before final status: {status:?}"
                        );
                    }
                    if !matches!(status, AgentStatus::Completed(_)) {
                        anyhow::bail!("memory consolidation agent {thread_id} ended with {status:?}");
                    }
                    return Ok(());
                }
                _ = status_poll_interval.tick() => {}
            }
        }
    }
}

fn is_final_agent_status(status: &AgentStatus) -> bool {
    !matches!(
        status,
        AgentStatus::PendingInit | AgentStatus::Running | AgentStatus::Interrupted
    )
}

#[async_trait]
impl InternalConsolidationThreadRuntime for ThreadManagerInternalConsolidationThreadRuntime {
    async fn spawn(
        &self,
        request: InternalThreadSpawnRequest,
    ) -> Result<InternalThreadSpawnResult> {
        let memory_root = &request.prompt.memory_root;
        if *memory_root != self.consolidation_prompt_root {
            anyhow::bail!(
                "internal consolidation workspace {} does not match runtime workspace {}",
                memory_root.display(),
                self.consolidation_prompt_root.display()
            );
        }
        let config = self.config.clone();
        let NewThread {
            thread_id, thread, ..
        } = self
            .thread_manager
            .start_thread(StartThreadOptions {
                session_source: Some(SessionSource::Internal(
                    InternalSessionSource::MemoryConsolidation,
                )),
                thread_source: Some(ThreadSource::MemoryConsolidation),
                ..StartThreadOptions::new(config)
            })
            .await
            .context("start internal memory consolidation thread")?;
        let submit_result = thread
            .start_turn_if_idle(
                TurnInputRequest::user_input(vec![UserInput::Text {
                    text: Self::consolidation_prompt(memory_root),
                    text_elements: Vec::new(),
                }])
                .on_start(TurnStartOptions {
                    turn_trigger: Some("memory_consolidation".to_owned()),
                    ..TurnStartOptions::default()
                }),
            )
            .await;
        if let Err(err) = submit_result {
            let _ = self.shutdown(thread_id, &thread).await;
            return Err(err).context("submit internal memory consolidation input");
        }
        match submit_result {
            Ok(StartIfIdleSubmission::Started { .. }) => {}
            Ok(submission) => {
                let _ = self.shutdown(thread_id, &thread).await;
                anyhow::bail!("memory consolidation input was not started: {submission:?}");
            }
            Err(_) => unreachable!("submit error handled above"),
        }
        Ok(InternalThreadSpawnResult { thread_id })
    }

    async fn wait_until_terminated(&self, thread_id: ThreadId) -> Result<()> {
        ThreadManagerInternalConsolidationThreadRuntime::wait_until_terminated(self, thread_id)
            .await
    }
}

/// Kogwistar-backed consolidation agent that delegates to an internal Codex
/// thread instead of writing artifacts from a one-shot completion response.
pub struct InternalConsolidationAgentRunner {
    prompt: ConsolidationThreadPrompt,
    runtime: Arc<dyn InternalConsolidationThreadRuntime>,
}

impl InternalConsolidationAgentRunner {
    pub fn new(memory_root: PathBuf, runtime: Arc<dyn InternalConsolidationThreadRuntime>) -> Self {
        Self {
            prompt: ConsolidationThreadPrompt { memory_root },
            runtime,
        }
    }
}

#[async_trait]
impl Phase2AgentRunner for InternalConsolidationAgentRunner {
    async fn run(
        &self,
        _inputs: &[Stage1OutputRecord],
        heartbeat: Arc<dyn Phase2Heartbeat>,
    ) -> Result<Phase2AgentStatus> {
        if !heartbeat.beat().await? {
            return Ok(Phase2AgentStatus::Errored);
        }
        let spawned = self
            .runtime
            .spawn(InternalThreadSpawnRequest {
                prompt: self.prompt.clone(),
            })
            .await?;
        self.runtime
            .wait_until_terminated(spawned.thread_id)
            .await?;
        Ok(Phase2AgentStatus::Completed)
    }
}

/// Kogwistar-backed lightweight consolidation agent: confirm ownership, run
/// one completion call over the selected stage-1 outputs, and write the
/// `MEMORY.md` and `memory_summary.md` artifacts into the workspace root.
/// Empty inputs consolidate deterministically without a model call, so an
/// idle workspace still reaches a validated baseline.
pub struct ConsolidationAgentRunner {
    completion: Arc<dyn MemoryCompletionClient>,
    model: String,
    root: PathBuf,
    internal_runtime: Option<Arc<dyn InternalConsolidationThreadRuntime>>,
}

impl ConsolidationAgentRunner {
    pub fn new(completion: Arc<dyn MemoryCompletionClient>, model: String, root: PathBuf) -> Self {
        Self {
            completion,
            model,
            root,
            internal_runtime: None,
        }
    }

    pub fn with_internal_thread_runtime(
        root: PathBuf,
        runtime: Arc<dyn InternalConsolidationThreadRuntime>,
    ) -> Self {
        Self {
            completion: Arc::new(UnavailableMemoryCompletion),
            model: String::new(),
            root,
            internal_runtime: Some(runtime),
        }
    }
}

#[async_trait]
impl Phase2AgentRunner for ConsolidationAgentRunner {
    async fn run(
        &self,
        inputs: &[Stage1OutputRecord],
        heartbeat: Arc<dyn Phase2Heartbeat>,
    ) -> Result<Phase2AgentStatus> {
        // Mirror the vendor ordering: confirm ownership before any model
        // work, so a lost lease never spends tokens or writes artifacts.
        if !heartbeat.beat().await? {
            return Ok(Phase2AgentStatus::Errored);
        }
        if let Some(runtime) = &self.internal_runtime {
            runtime
                .spawn(InternalThreadSpawnRequest {
                    prompt: ConsolidationThreadPrompt {
                        memory_root: self.root.clone(),
                    },
                })
                .await?;
            return Ok(Phase2AgentStatus::Completed);
        }
        if inputs.is_empty() {
            write_artifacts(&self.root, EMPTY_MEMORY_BODY)?;
            return Ok(Phase2AgentStatus::Completed);
        }
        let response = self
            .completion
            .complete(&MemoryCompletionRequest {
                model: self.model.clone(),
                system_prompt: CONSOLIDATION_SYSTEM_PROMPT.to_owned(),
                input_text: render_consolidation_input(inputs),
            })
            .await?;
        write_artifacts(&self.root, &response)?;
        Ok(Phase2AgentStatus::Completed)
    }
}

/// Renders the selected stage-1 outputs as the consolidation input.
fn render_consolidation_input(inputs: &[Stage1OutputRecord]) -> String {
    let mut rendered =
        String::from("Consolidate the following stage-1 memories into one memory text.\n\n");
    for input in inputs {
        writeln!(rendered, "## Thread `{}`", input.thread_id)
            .expect("writing to a String cannot fail");
        writeln!(rendered, "rollout_summary: {}", input.rollout_summary)
            .expect("writing to a String cannot fail");
        if !input.raw_memory.is_empty() {
            writeln!(rendered, "raw_memory:\n{}", input.raw_memory)
                .expect("writing to a String cannot fail");
        }
        rendered.push('\n');
    }
    rendered
}

/// Writes the consolidation artifacts mirroring the vendor layout: `MEMORY.md`
/// carries the consolidated memory (V1), and `memory_summary.md` must start
/// with the `v1` marker line the artifact validation checks.
fn write_artifacts(root: &Path, memory_body: &str) -> Result<()> {
    std::fs::create_dir_all(root)
        .with_context(|| format!("create memory workspace root {}", root.display()))?;
    let memory_path = root.join("MEMORY.md");
    std::fs::write(
        &memory_path,
        format!("# Consolidated Memory\n\n{memory_body}\n"),
    )
    .with_context(|| {
        format!(
            "write consolidated memory artifact {}",
            memory_path.display()
        )
    })?;
    let summary_path = root.join("memory_summary.md");
    std::fs::write(
        &summary_path,
        format!("v1\n\n# Memory Summary\n\n{}\n", memory_body.trim()),
    )
    .with_context(|| format!("write memory summary artifact {}", summary_path.display()))?;
    Ok(())
}

/// Builds the locked-down config for the internal consolidation thread,
/// mirroring the vendor `get_config` in `memories/write`.
///
/// The returned config is ephemeral, scoped to `memory_root`, disables
/// recursive memory generation/use, strips MCP servers, disables interactive
/// approval, and restricts the network sandbox. Features that are not needed
/// for consolidation (`Collab`, `MemoryTool`, `Apps`, `Plugins`,
/// `SkillMcpDependencyInstall`) are disabled.
pub fn build_internal_consolidation_config(
    config: &Config,
    memory_root: &Path,
    consolidation_model: &str,
    service_tier: &str,
) -> Result<Config> {
    use codex_core_api::AbsolutePathBuf;
    use codex_core_api::Constrained;
    use codex_protocol::openai_models::ReasoningEffort;
    use codex_protocol::permissions::NetworkSandboxPolicy;
    use codex_protocol::protocol::AskForApproval;

    let mut internal = config.clone();

    let abs_memory_root = AbsolutePathBuf::from_absolute_path(memory_root)
        .with_context(|| format!("resolve memory root {}", memory_root.display()))?;
    internal.cwd = abs_memory_root.clone();
    internal.workspace_roots = vec![abs_memory_root.clone()];
    internal.workspace_roots_explicit = true;

    internal.ephemeral = true;
    internal.memories.generate_memories = false;
    internal.memories.use_memories = false;
    internal.notify = None;
    internal.include_apps_instructions = false;
    internal.mcp_servers = Constrained::allow_only(std::collections::HashMap::new());
    internal.permissions.approval_policy = Constrained::allow_only(AskForApproval::Never);

    // Preserve parent permission profile semantics:
    // Managed -> workspace-write + restricted network on memory_root.
    // Disabled/External -> preserve as-is.
    let parent_profile = internal.permissions.permission_profile().clone();
    let new_profile = if matches!(
        parent_profile,
        codex_protocol::models::PermissionProfile::Managed { .. }
    ) {
        codex_protocol::models::PermissionProfile::workspace_write_with(
            std::slice::from_ref(&abs_memory_root),
            NetworkSandboxPolicy::Restricted,
            true,
            true,
        )
    } else {
        parent_profile
    };
    internal
        .permissions
        .set_permission_profile(new_profile)
        .context("apply internal consolidation permission profile")?;
    internal
        .permissions
        .set_workspace_roots(vec![abs_memory_root]);

    // Disable features not needed for consolidation.
    internal
        .features
        .disable(codex_core_api::Feature::Collab)
        .context("disable collaboration for internal consolidation")?;
    internal
        .features
        .disable(codex_core_api::Feature::MemoryTool)
        .context("disable memory tool for internal consolidation")?;
    internal
        .features
        .disable(codex_core_api::Feature::Apps)
        .context("disable apps for internal consolidation")?;
    internal
        .features
        .disable(codex_core_api::Feature::Plugins)
        .context("disable plugins for internal consolidation")?;
    internal
        .features
        .disable(codex_core_api::Feature::SkillMcpDependencyInstall)
        .context("disable skill MCP dependency installation")?;

    internal.model = Some(consolidation_model.to_owned());
    internal.service_tier = Some(service_tier.to_owned());
    internal.model_reasoning_effort = Some(ReasoningEffort::Medium);

    Ok(internal)
}
