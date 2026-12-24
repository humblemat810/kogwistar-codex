//! Git-baseline memory workspace behind the `Phase2Workspace` seam.
//!
//! The vendor implements this with `codex-git-utils` (gix-based baseline
//! replacement, bounded diffs, and a `.codex-baseline` control directory).
//! This seam mirrors the contract with the git CLI behind a small runner
//! trait, so the workspace is exercised by real-git temp-repo integration
//! tests while orchestration tests keep the injected fake. Deliberate
//! deviations: the baseline keeps an existing `.git` instead of replacing
//! stale metadata, the diff covers `git status` plus `git diff` output
//! instead of a gix walk, and the vendor's extension-resource pruning and
//! symlink removal are out of scope for the bounded default.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use chrono::DateTime;
use codex_protocol::MemoryVersion;

use crate::memory_jobs::Stage1OutputRecord;
use crate::memory_phase2_worker::Phase2Workspace;

const WORKSPACE_DIFF_FILENAME: &str = "phase2_workspace_diff.md";
const ROLLOUT_SUMMARIES_DIR: &str = "rollout_summaries";
const RAW_MEMORIES_FILENAME: &str = "raw_memories.md";
/// Bounds the rendered diff file, mirroring the vendor 4 MiB cap.
const MAX_DIFF_BYTES: usize = 4 * 1024 * 1024;

/// Runs git in the workspace root. Kept behind a trait so the workspace is
/// testable with the real CLI while future bindings can swap implementations.
#[async_trait]
pub trait GitRunner: Send + Sync {
    async fn run(&self, root: &Path, args: &[&str]) -> Result<String>;
}

/// Git CLI runner mirroring the vendor baseline operations through the
/// system `git` binary.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemGitRunner;

#[async_trait]
impl GitRunner for SystemGitRunner {
    async fn run(&self, root: &Path, args: &[&str]) -> Result<String> {
        let output = tokio::process::Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .output()
            .await
            .with_context(|| format!("run git {} in {}", args.join(" "), root.display()))?;
        if !output.status.success() {
            anyhow::bail!(
                "git {} failed in {}: {}",
                args.join(" "),
                root.display(),
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&output.stdout).to_string())
    }
}

/// Kogwistar-backed mirror of the vendor phase-2 memory workspace: a git
/// baseline repository for the memories root that receives synced stage-1
/// inputs, the diff file handed to the consolidation agent, and the
/// consolidation artifacts validated before the baseline is reset.
pub struct GitMemoryWorkspace {
    root: PathBuf,
    git: Arc<dyn GitRunner>,
    version: MemoryVersion,
}

impl GitMemoryWorkspace {
    pub fn new(root: PathBuf, git: Arc<dyn GitRunner>, version: MemoryVersion) -> Self {
        Self { root, git, version }
    }

    /// Ensures the memories root layout, then keeps or creates the git
    /// baseline. A fresh baseline gets an empty commit so pre-existing
    /// working files remain visible to the next consolidation as additions.
    async fn ensure_baseline(&self) -> Result<()> {
        if self.root.join(".git").exists() {
            return Ok(());
        }
        self.git.run(&self.root, &["init"]).await?;
        self.git
            .run(&self.root, &["config", "user.name", "kogwistar-memory"])
            .await?;
        self.git
            .run(
                &self.root,
                &["config", "user.email", "kogwistar-memory@localhost"],
            )
            .await?;
        self.git
            .run(
                &self.root,
                &["commit", "--allow-empty", "-m", "memory baseline"],
            )
            .await?;
        Ok(())
    }

    /// Mirrors the vendor `validate_consolidation_artifacts_for_version`.
    async fn check_artifacts(&self) -> Result<()> {
        if self.version == MemoryVersion::V1 {
            let memory_path = self.root.join("MEMORY.md");
            let metadata = tokio::fs::metadata(&memory_path).await.with_context(|| {
                format!(
                    "read consolidated memory artifact {}",
                    memory_path.display()
                )
            })?;
            anyhow::ensure!(
                metadata.is_file(),
                "consolidated memory artifact is not a file: {}",
                memory_path.display()
            );
        }
        let summary_path = self.root.join("memory_summary.md");
        let summary = tokio::fs::read_to_string(&summary_path)
            .await
            .with_context(|| format!("read memory summary artifact {}", summary_path.display()))?;
        anyhow::ensure!(
            summary.lines().next() == Some("v1"),
            "memory summary artifact does not start with v1: {}",
            summary_path.display()
        );
        if self.version == MemoryVersion::V2 {
            anyhow::ensure!(is_valid_v2_summary(&summary), "invalid v2 memory summary");
        }
        Ok(())
    }
}

#[async_trait]
impl Phase2Workspace for GitMemoryWorkspace {
    async fn prepare(&self) -> Result<()> {
        ensure_layout(&self.root).await?;
        remove_workspace_diff(&self.root).await;
        self.ensure_baseline().await
    }

    /// Syncs the current stage-1 inputs into the workspace and reports
    /// whether the managed workspace files actually changed, mirroring the
    /// vendor's git-diff-based change detection.
    async fn sync_inputs(&self, inputs: &[Stage1OutputRecord]) -> Result<bool> {
        ensure_layout(&self.root).await?;
        let desired = desired_workspace_files(inputs, self.version);
        let current = current_workspace_files(&self.root).await?;
        let changed = desired != current;
        if !changed {
            return Ok(false);
        }
        for path in current.keys() {
            if !desired.contains_key(path) {
                let absolute = self.root.join(path);
                tokio::fs::remove_file(&absolute)
                    .await
                    .with_context(|| format!("prune workspace file {}", absolute.display()))?;
            }
        }
        for (path, contents) in &desired {
            if current.get(path).map(String::as_str) == Some(contents.as_str()) {
                continue;
            }
            let absolute = self.root.join(path);
            if let Some(parent) = absolute.parent() {
                tokio::fs::create_dir_all(parent)
                    .await
                    .with_context(|| format!("create workspace directory {}", parent.display()))?;
            }
            tokio::fs::write(&absolute, contents)
                .await
                .with_context(|| format!("write workspace file {}", absolute.display()))?;
        }
        Ok(true)
    }

    async fn artifacts_valid(&self) -> bool {
        self.check_artifacts().await.is_ok()
    }

    /// Persists `phase2_workspace_diff.md` with a bounded git-style diff
    /// from the current baseline, mirroring the vendor's agent prompt
    /// artifact.
    async fn write_diff(&self) -> Result<()> {
        let status = self.git.run(&self.root, &["status", "--porcelain"]).await?;
        let diff = self.git.run(&self.root, &["diff", "HEAD"]).await?;
        let mut rendered = String::from(
            "# Memory Workspace Diff\n\n\
             Generated by Kogwistar before Phase 2 memory consolidation. Read this file first and do not edit it.\n\n\
             ## Status\n",
        );
        if status.trim().is_empty() && diff.trim().is_empty() {
            rendered.push_str("- none\n");
        } else {
            for line in status.lines() {
                rendered.push_str("- ");
                rendered.push_str(line);
                rendered.push('\n');
            }
            rendered.push_str("\n## Diff\n\n```diff\n");
            append_bounded_diff(&mut rendered, &diff);
            rendered.push_str("```\n");
        }
        let path = self.root.join(WORKSPACE_DIFF_FILENAME);
        tokio::fs::write(&path, rendered)
            .await
            .with_context(|| format!("write memory workspace diff file {}", path.display()))?;
        Ok(())
    }

    async fn validate_artifacts(&self) -> Result<()> {
        self.check_artifacts().await
    }

    /// Marks the current workspace as the new baseline. The generated diff
    /// file is removed before the reset so deleted memory content is not
    /// retained in the prompt artifact.
    async fn reset_baseline(&self) -> Result<()> {
        remove_workspace_diff(&self.root).await;
        self.git.run(&self.root, &["add", "-A"]).await?;
        let status = self.git.run(&self.root, &["status", "--porcelain"]).await?;
        if !status.trim().is_empty() {
            self.git
                .run(&self.root, &["commit", "-m", "memory baseline"])
                .await?;
        }
        Ok(())
    }
}

/// Mirrors the vendor `ensure_layout`: create the memories root and the
/// rollout summaries directory, and reject a symlinked root.
async fn ensure_layout(root: &Path) -> Result<()> {
    tokio::fs::create_dir_all(root)
        .await
        .with_context(|| format!("create memory workspace root {}", root.display()))?;
    anyhow::ensure!(
        !tokio::fs::symlink_metadata(root)
            .await
            .with_context(|| format!("read memory workspace root {}", root.display()))?
            .file_type()
            .is_symlink(),
        "memory root cannot be a symbolic link: {}",
        root.display()
    );
    tokio::fs::create_dir_all(root.join(ROLLOUT_SUMMARIES_DIR))
        .await
        .with_context(|| {
            format!(
                "create rollout summaries directory {}",
                root.join(ROLLOUT_SUMMARIES_DIR).display()
            )
        })?;
    Ok(())
}

/// Removes the generated diff artifact; missing is fine.
async fn remove_workspace_diff(root: &Path) {
    let _ = tokio::fs::remove_file(root.join(WORKSPACE_DIFF_FILENAME)).await;
}

/// Builds the desired managed-file state: V1 rebuilds `raw_memories.md`
/// from the stage-1 outputs, and both versions keep one rollout summary
/// file per retained output.
fn desired_workspace_files(
    inputs: &[Stage1OutputRecord],
    version: MemoryVersion,
) -> BTreeMap<PathBuf, String> {
    let mut files = BTreeMap::new();
    for input in inputs {
        let stem = rollout_summary_stem(input);
        files.insert(
            PathBuf::from(ROLLOUT_SUMMARIES_DIR).join(format!("{stem}.md")),
            render_rollout_summary_file(input),
        );
    }
    if version == MemoryVersion::V1 {
        files.insert(
            PathBuf::from(RAW_MEMORIES_FILENAME),
            render_raw_memories_file(inputs),
        );
    }
    files
}

/// Reads the current managed-file state from disk.
async fn current_workspace_files(root: &Path) -> Result<BTreeMap<PathBuf, String>> {
    let mut files = BTreeMap::new();
    let raw_path = root.join(RAW_MEMORIES_FILENAME);
    if raw_path.is_file() {
        files.insert(
            PathBuf::from(RAW_MEMORIES_FILENAME),
            tokio::fs::read_to_string(&raw_path)
                .await
                .with_context(|| format!("read {}", raw_path.display()))?,
        );
    }
    let summaries_dir = root.join(ROLLOUT_SUMMARIES_DIR);
    let mut entries = match tokio::fs::read_dir(&summaries_dir).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(files);
        }
        Err(error) => {
            return Err(anyhow!(error)).with_context(|| {
                format!(
                    "read rollout summaries directory {}",
                    summaries_dir.display()
                )
            });
        }
    };
    while let Some(entry) = entries
        .next_entry()
        .await
        .context("list rollout summaries directory")?
    {
        let path = entry.path();
        if path.extension().and_then(|extension| extension.to_str()) != Some("md") {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        files.insert(
            PathBuf::from(ROLLOUT_SUMMARIES_DIR).join(name),
            tokio::fs::read_to_string(&path)
                .await
                .with_context(|| format!("read {}", path.display()))?,
        );
    }
    Ok(files)
}

/// Deterministic per-output summary stem. The vendor appends a UUID
/// timestamp fragment and short hash; thread id plus source update time is
/// already unique per output row, so the mirror keeps it simple.
fn rollout_summary_stem(input: &Stage1OutputRecord) -> String {
    let mut stem = format!("{}-{}", input.thread_id, input.source_updated_at);
    if let Some(slug) = input.rollout_slug.as_deref() {
        let sanitized: String = slug
            .chars()
            .map(|character| {
                if character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.') {
                    character
                } else {
                    '-'
                }
            })
            .take(60)
            .collect();
        if !sanitized.is_empty() {
            stem.push('-');
            stem.push_str(&sanitized);
        }
    }
    stem
}

fn render_rollout_summary_file(input: &Stage1OutputRecord) -> String {
    format!(
        "# Rollout Summary\n\nthread: {}\nupdated_at: {}\nslug: {}\n\n{}\n",
        input.thread_id,
        rfc3339(input.source_updated_at),
        input.rollout_slug.as_deref().unwrap_or("none"),
        input.rollout_summary.trim()
    )
}

/// Mirrors the vendor `rebuild_raw_memories_file`: a merged raw-memories
/// file in stable thread order, or the empty marker when nothing is
/// retained.
fn render_raw_memories_file(inputs: &[Stage1OutputRecord]) -> String {
    let mut body = String::from("# Raw Memories\n\n");
    if inputs.is_empty() {
        body.push_str("No raw memories yet.\n");
        return body;
    }
    body.push_str("Merged stage-1 raw memories (stable ascending thread-id order):\n\n");
    for input in inputs {
        let stem = rollout_summary_stem(input);
        let _ = writeln!(
            body,
            "## Thread `{thread}`\nupdated_at: {updated_at}\nrollout_summary_file: {stem}.md\n\n{raw}\n\n",
            thread = input.thread_id,
            updated_at = rfc3339(input.source_updated_at),
            raw = input.raw_memory.trim(),
        );
    }
    body
}

fn rfc3339(epoch_seconds: i64) -> String {
    DateTime::from_timestamp(epoch_seconds, 0)
        .map(|timestamp| timestamp.to_rfc3339())
        .unwrap_or_else(|| epoch_seconds.to_string())
}

/// Mirrors the vendor's bounded diff rendering.
fn append_bounded_diff(rendered: &mut String, diff: &str) {
    if diff.len() <= MAX_DIFF_BYTES {
        rendered.push_str(diff);
        if !diff.ends_with('\n') {
            rendered.push('\n');
        }
        return;
    }
    let mut boundary = MAX_DIFF_BYTES;
    while !diff.is_char_boundary(boundary) {
        boundary -= 1;
    }
    rendered.push_str(&diff[..boundary]);
    if !rendered.ends_with('\n') {
        rendered.push('\n');
    }
    let _ = writeln!(
        rendered,
        "\n[workspace diff truncated at {MAX_DIFF_BYTES} bytes]\n"
    );
}

/// Mirrors the vendor V2 summary layout check.
fn is_valid_v2_summary(summary: &str) -> bool {
    summary.lines().next() == Some("v1")
        && summary.len() < 10_000
        && [
            "## User Profile",
            "## User preferences",
            "## General Tips",
            "## What's in Memory",
        ]
        .iter()
        .all(|heading| summary.lines().any(|line| line.trim() == *heading))
}
