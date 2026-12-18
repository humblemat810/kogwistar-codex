# Kogwistar Codex Integration

Rust implementations of OpenAI Codex storage traits backed by Kogwistar graph
and event primitives. This repository follows
[ADR-001](doc/adr_codex_kogwistar_replacement.md); it is not a Python
compatibility layer and does not redefine Codex interfaces.

## Current Scope

- `KogwistarAgentGraphStore` implements Codex `AgentGraphStore`, including
  single-parent replacement, status filters, sorted breadth-first descendants,
  cycle protection, and workspace isolation.
- `KogwistarQueueStore` implements Codex pending-input `QueueStore`, including
  enqueue/update/delete/reorder, pagination, capacity, revision watch, and
  serialized concurrent mutations through cloned adapter handles.
- `KogwistarAttachmentStore` implements Codex `AttachmentStore` for persistent
  graph attachments, ephemeral inline content, metadata resolution, and
  missing-reference behavior.
- `KogwistarThreadStore` currently supports legacy and paginated thread creation, raw
  rollout append, resume/replay, history loading, and basic reads through
  Kogwistar thread nodes, item nodes, and lineage edges. Metadata patches,
  archive/unarchive, atomic lifecycle deletion, canonical/explicit resume,
  latest model context, rollout-path recovery, and filtered/paginated thread
  discovery are also covered. Session model IDs are graph-persisted and cleaned
  up on thread deletion. Turn/item pagination, lifecycle projection,
  history-head cursors, fixed original-history ranges, and root fork snapshots
  with source revalidation, compaction-preview recovery, and inherited-lineage
  boundaries are covered too. Replacement-rollout reverts preserve the old
  segments while hiding the reverted suffix.
- `KogwistarGoalStore` persists goal snapshots and continuation deferrals as
  canonical events with CAS-guarded projection checkpoints. Insert/update,
  expected-goal-ID checks, and all usage-accounting modes share the same replay
  path. Checkpoint plus event-tail recovery is verified against full replay.
  The remaining concrete `StateRuntime` integration seam is described in
  [`doc/state_runtime_seam.md`](doc/state_runtime_seam.md).
- `KogwistarReadStateStore` keeps per-thread unread positions and terminal-event
  dedupe keys in the same event/checkpoint model. Revision conflicts, attention
  dedupe, missing-thread behavior, and stale-checkpoint recovery are covered.
- `KogwistarProjectStore` provides project CRUD, idempotency keys, roots,
  position/recency pagination, thread assignment, and deletion cleanup. Registry
  replay drives both position ordering and recency-cursor transitions.
- `KogwistarLogStore` stores append/prune events for filtered log queries,
  feedback-tail formatting, per-partition retention, idempotent maintenance,
  and replay-backed recovery.
- `KogwistarHistoryMemory` indexes rollout items for vector retrieval with
  canonical documents and related edges. `search_codex_history` exposes the
  same path over MCP; the isolated live Codex experiment passes with
  deterministic lexical vectors. OpenAI-compatible embeddings have
  authenticated HTTP, timeout, and response-validation coverage. The LLM-Wiki
  client performs authenticated MCP `memory_recall`, `memory_review`, and
  `memory_capture` calls. Bounded evidence extraction and review-backed
  consolidation feed the same client, excluding review-only IDs on capture.
- `kogwistar_codex` is a custom ThreadManager binary that injects
  `KogwistarThreadStore`, `KogwistarAgentGraphStore`, and
  `KogwistarAttachmentStore` directly into Codex. Its real-turn experiment
  returned 17 canonical history items at revision 15; see
  [`doc/core_write_through_experiment.md`](doc/core_write_through_experiment.md).

The verified backend is Kogwistar `InMemoryStore`. Full `StateRuntime`, parser,
memory, compaction, governed execution, PostgreSQL,
and cross-process distributed authority remain open. See the
[Codex replacement tracklist](doc/codex_replacement_tracklist.md) before
treating any ADR phase as complete.

## Dependencies

- Rust 1.95 or newer.
- OpenAI Codex traits at `cc02805fc5bdf6690c3aae14678d5785c55909f8`, vendored
  locally by `scripts/vendor-codex.sh`.
- Kogwistar store crates at
  `e9673aa70ec933d1f4a8d33b35d31322329d4011`, imported directly from GitHub.

Vendor Codex on Linux, macOS, or WSL:

```bash
./scripts/vendor-codex.sh
```

Or use these PowerShell commands:

```powershell
git clone --filter=blob:none https://github.com/openai/codex.git vendor/openai-codex
git -C vendor/openai-codex checkout --detach cc02805fc5bdf6690c3aae14678d5785c55909f8
```

## Validation

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

The frozen batches pass 59/59 on Linux. GitHub Actions runs the same three
commands after vendoring Codex.

Native Windows compilation is currently blocked by an upstream Codex PTY
type mismatch, not by these adapters. The reproduction and suggested upstream
fix are documented in
[`doc/upstream_codex_windows_build_issue.md`](doc/upstream_codex_windows_build_issue.md).
