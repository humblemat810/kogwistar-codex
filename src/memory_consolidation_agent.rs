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

use anyhow::{Context, Result};
use async_trait::async_trait;
use codex_protocol::ThreadId;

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
        self.runtime
            .spawn(InternalThreadSpawnRequest {
                prompt: self.prompt.clone(),
            })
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
