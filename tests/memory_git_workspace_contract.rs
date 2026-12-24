use std::sync::Arc;

use codex_protocol::{MemoryVersion, ThreadId};
use kogwistar_codex::{GitMemoryWorkspace, Phase2Workspace, Stage1OutputRecord, SystemGitRunner};
use tempfile::TempDir;

fn thread_id(value: u128) -> ThreadId {
    ThreadId::from_u128(value)
}

fn stage1_output_record(
    thread: ThreadId,
    raw_memory: &str,
    rollout_summary: &str,
    rollout_slug: Option<&str>,
) -> Stage1OutputRecord {
    Stage1OutputRecord {
        thread_id: thread,
        source_updated_at: 1_700_000_000,
        raw_memory: raw_memory.to_owned(),
        rollout_summary: rollout_summary.to_owned(),
        rollout_slug: rollout_slug.map(str::to_owned),
        generated_at: 1_700_000_000,
        usage_count: 0,
        last_usage: None,
    }
}

fn build_workspace(dir: &TempDir, version: MemoryVersion) -> GitMemoryWorkspace {
    GitMemoryWorkspace::new(
        dir.path().join("memories"),
        Arc::new(SystemGitRunner),
        version,
    )
}

#[tokio::test]
async fn git_workspace_prepare_sync_diff_validate_reset_roundtrip() {
    let dir = TempDir::new().unwrap();
    let workspace = build_workspace(&dir, MemoryVersion::V1);
    let root = dir.path().join("memories");

    workspace.prepare().await.unwrap();
    assert!(root.join(".git").exists());
    assert!(root.join("rollout_summaries").is_dir());

    let inputs = vec![
        stage1_output_record(thread_id(4001), "raw one", "summary one", Some("slug-one")),
        stage1_output_record(thread_id(4002), "raw two", "summary two", None),
    ];
    assert!(workspace.sync_inputs(&inputs).await.unwrap());
    assert!(root.join("raw_memories.md").exists());
    let raw_memories = std::fs::read_to_string(root.join("raw_memories.md")).unwrap();
    assert!(raw_memories.contains("raw one"));
    assert!(raw_memories.contains("raw two"));
    let summary_names: Vec<String> = std::fs::read_dir(root.join("rollout_summaries"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    assert_eq!(summary_names.len(), 2);
    assert!(summary_names.iter().all(|name| name.ends_with(".md")));

    // A second identical sync reports no workspace changes.
    assert!(!workspace.sync_inputs(&inputs).await.unwrap());

    // A fresh baseline has no valid consolidation artifacts.
    assert!(!workspace.artifacts_valid().await);

    workspace.write_diff().await.unwrap();
    let diff = std::fs::read_to_string(root.join("phase2_workspace_diff.md")).unwrap();
    assert!(diff.starts_with("# Memory Workspace Diff"));

    // Simulate the consolidation agent writing its artifacts.
    std::fs::write(root.join("MEMORY.md"), "# Consolidated memory\n").unwrap();
    std::fs::write(root.join("memory_summary.md"), "v1\n\n# Memory Summary\n").unwrap();
    assert!(workspace.artifacts_valid().await);
    workspace.validate_artifacts().await.unwrap();

    workspace.reset_baseline().await.unwrap();
    // The generated diff artifact is removed before the baseline reset.
    assert!(!root.join("phase2_workspace_diff.md").exists());
    // Artifacts survive the baseline reset and keep the workspace clean.
    assert!(workspace.artifacts_valid().await);
    assert!(!workspace.sync_inputs(&inputs).await.unwrap());
}

#[tokio::test]
async fn git_workspace_artifacts_valid_probe() {
    let dir = TempDir::new().unwrap();
    let workspace = build_workspace(&dir, MemoryVersion::V1);
    let root = dir.path().join("memories");
    workspace.prepare().await.unwrap();

    // Nothing written yet.
    assert!(!workspace.artifacts_valid().await);

    // A memory file without a summary artifact is still invalid.
    std::fs::write(root.join("MEMORY.md"), "# Consolidated memory\n").unwrap();
    assert!(!workspace.artifacts_valid().await);

    // A summary without the v1 marker line is invalid.
    std::fs::write(root.join("memory_summary.md"), "no version marker\n").unwrap();
    assert!(!workspace.artifacts_valid().await);
    assert!(workspace.validate_artifacts().await.is_err());

    // The complete V1 artifact pair validates.
    std::fs::write(root.join("memory_summary.md"), "v1\n\n# Memory Summary\n").unwrap();
    assert!(workspace.artifacts_valid().await);
    workspace.validate_artifacts().await.unwrap();

    // V2 additionally requires the sectioned summary layout.
    let v2_dir = TempDir::new().unwrap();
    let v2_workspace = build_workspace(&v2_dir, MemoryVersion::V2);
    let v2_root = v2_dir.path().join("memories");
    v2_workspace.prepare().await.unwrap();
    std::fs::write(
        v2_root.join("memory_summary.md"),
        "v1\n\n# Memory Summary\n",
    )
    .unwrap();
    assert!(!v2_workspace.artifacts_valid().await);
    assert!(v2_workspace.validate_artifacts().await.is_err());
    std::fs::write(
        v2_root.join("memory_summary.md"),
        "v1\n\n## User Profile\n\n## User preferences\n\n## General Tips\n\n## What's in Memory\n",
    )
    .unwrap();
    assert!(v2_workspace.artifacts_valid().await);
    v2_workspace.validate_artifacts().await.unwrap();
}
