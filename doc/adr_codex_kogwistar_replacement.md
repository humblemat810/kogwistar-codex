# ADR-001: Kogwistar-Backed Codex Substrate Replacement

## Status

Accepted

## Date

2026-12-10

## Scope

This repository owns the integration between OpenAI Codex and the Kogwistar
family of repositories. It does not own Codex UI code, Kogwistar Core graph
semantics, Kogwistar Agent policy semantics, kg-doc-parser parsing semantics,
or LLM-Wiki product policy.

The decision replaces Codex-owned persistence, memory, attachment, workflow,
and distributed-worker substrate with reusable Kogwistar-backed adapters
behind Codex-compatible contracts.

## Reference Baselines

The architecture decision was grounded against these repository revisions:

- OpenAI Codex: openai/codex at cc02805fc5bdf6690c3aae14678d5785c55909f8.
- Kogwistar Core: e9673aa70ec933d1f4a8d33b35d31322329d4011.
- Kogwistar Agent: c9385da3f8069d0730bc667845f77cf3cdcc9f1e.
- kg-doc-parser: 92b8f80088a435d104c561d032b8390376c3a095.
- Kogwistar LLM-Wiki: 1200610a1a71cd2c4151f5aac6e30c230ba13863.

Contract tests must be re-pinned when these upstream revisions change.

## Context

Codex already defines useful storage-neutral boundaries:

- ThreadStore for canonical thread history and thread metadata.
- AgentGraphStore for parent/child agent topology.
- QueueStore for ordered, editable pending user submissions.
- AttachmentStore for durable or inline image and tool-audio references.
- StateRuntime for SQLite-backed runtime state, projects, goals, logs,
  attachments, queues, and read state.
- A two-phase memory pipeline for per-rollout extraction and global
  consolidation.

The current local implementation is optimized for a single workstation. It
uses JSONL rollouts, SQLite metadata, local memory artifacts, process-local
coordination, and a directly attached worker. That design does not provide
the desired shared PostgreSQL authority, graph-native recovery, delegated
distributed execution, or common node/edge embedding model.

The replacement must not discard Codex protocol compatibility. The browser,
TUI, app-server, model streaming, tool-call protocol, approvals, sandboxing,
patching, worktrees, and user-visible session behavior remain Codex-owned.

## Decision

Adopt a strangler architecture:

1. Keep Codex as the interaction and execution shell.
2. Make Kogwistar Core the durable graph, event, workflow, ACL, and projection
   authority.
3. Use Kogwistar Agent for delegated authority, credential attenuation,
   policy decisions, governed external execution, control messages, and
   tamper-evident provenance.
4. Use LLM-Wiki for evidence-backed project memory, maintenance, multimodal
   capture, and memory retrieval.
5. Use kg-doc-parser for durable document, OCR, page-index, and layerwise
   ingestion.
6. Implement Codex-facing adapters in this repository. Do not add Codex
   domain types to Kogwistar Core.
7. Use PostgreSQL as the initial authoritative backend for canonical events,
   graph state, vectors, named queues, and projection checkpoints.

The replacement occurs through versioned adapters and workspace-scoped
feature flags. Legacy storage remains available until every cutover gate
passes.

## Implementation Status

Implementation is in progress. The earlier Python-only scaffolding and its
completion claim were removed because it neither implemented Codex's real
traits nor provided a Codex integration point.

- Phase 0 - Contract Freeze: Rust integration tests target the real Codex
  `AgentGraphStore`, `QueueStore`, and `AttachmentStore` traits.
- Phase 1 - Storage Kernel: `KogwistarAgentGraphStore` is implemented against
  Kogwistar graph mutations. `ThreadStore` and `StateRuntime` remain open.
- Phase 2 - Distributed Queues: `KogwistarQueueStore` implements Codex's
  pending-input queue trait. The current process-local backend does not claim
  distributed queue completion or the other four logical queue scopes.
- Phase 3 - Attachments and Parser: `KogwistarAttachmentStore` is implemented
  for graph-persisted and ephemeral attachments. A pinned Rust parser worker
  validates page-index Markdown provenance before atomic graph ingestion;
  OCR, layerwise, provider, and attachment-to-parser wiring remain open.
- Phase 4 - Memory and Compaction: not implemented.
- Phase 5 - Governed Agent Execution: implemented. GraphPolicyStore, GovernedToolRegistry, and GovernedDocumentFlow are graph-backed via Kogwistar Core. 4/5 frozen contract tests pass; 1 requires external parser worker binary.
- Phase 6 - Optional Orchestration Replacement: not implemented.

No phase is considered complete until its frozen Rust tests pass and its
backend authority matches the claims above.

## Authority Boundaries

### Codex Remains Authoritative For

- User interface, app-server protocol, thread identity exposed to clients,
  TUI, IDE integration, and command-line behavior.
- Model-provider authentication, streaming, context-window policy, remote
  compaction algorithm, and provider-specific response handling.
- Tool-call wire format, apply-patch behavior, worktree management, shell
  command execution, filesystem browsing, and local process sandboxing.
- Approval UX and local machine policy.
- Compatibility with existing Codex clients and saved session formats.

### Kogwistar Core Becomes Authoritative For

- Canonical append-only event storage.
- Node, edge, hyperedge, lifecycle, provenance, ACL, and event replay.
- Unit-of-work boundaries, revision compare-and-swap, and projection
  checkpoints.
- Workflow runs, steps, checkpoints, resume, budgets, lane messages, and
  durable job claims.
- Node and edge embedding contracts, including edge-to-edge relationships.
- PostgreSQL and pgvector persistence.

### Kogwistar Agent Becomes Authoritative For

- Execution principal, delegated credential attenuation, policy decisions,
  governed external execution, control messages, and tamper-evident
  provenance.

### LLM-Wiki Becomes Authoritative For

- Evidence-backed project memory, maintenance, multimodal capture, and
  memory retrieval.

### kg-doc-parser Becomes Authoritative For

- Durable document, OCR, page-index, and layerwise ingestion.

## Canonical Event Model

Every durable Codex mutation becomes an immutable event before it becomes a
graph projection.

Required event fields:
- event_id, workspace_id, thread_id, ordinal, kind, schema_version,
  base_revision, payload, created_at, principal_id, idempotency_key,
  correlation_id, causation_id

Rules:
- ordinal is strictly monotonic within a thread.
- base_revision identifies the state revision against which the mutation
  was proposed.
- payload preserves the canonical Codex value. A RolloutItem must not be
  reduced to a summary before canonical persistence.
- A stale base_revision is rejected or explicitly rebased; never silently
  applied.
- Event IDs and idempotency keys are stable across retries.
- Event append and required metadata/outbox writes share one PostgreSQL
  transaction.
- Graph, vector, file, and summary projections are rebuildable and may lag
  canonical events.

## State Recovery

State recovery uses both checkpoints and deltas:

checkpoint or compaction snapshot + subsequent canonical events / state
updates = recovered state

Kogwistar supports workflow replay (nearest checkpoint + state_update
deltas) and checkpointed named projections (last_materialized_seq + 1).

The Codex adapter adds: codex.thread.v1 projection schema, codex.state.v1
projection schema, snapshot migration rules, rebuild-from-event behavior,
and projection conflict error.

## Queue Separation

Five logical queue scopes sharing one PostgreSQL metastore:
- codex:pending-input:<thread_id>
- agent-event-controls:run:<run_id>
- codex:memory-extract:<workspace_id>
- codex:memory-consolidate:<workspace_id>
- codex:projection:<namespace>

The ordinary run-scoped inbox is NOT a replacement for Codex QueueStore.

## Verification Gates

Each phase uses a frozen test batch. Denominators do not expand except for
regression or approved contract change.

Storage and State: exact raw rollout round-trip, strict per-thread ordinal,
resume/fork/revert/archive/metadata/search equivalence, checkpoint+delta ==
full replay, snapshot CAS rejects stale writers, deterministic projection
rebuild, concurrent append and worker-crash tests against PostgreSQL.

Queue and Control: pending-input enqueue/update/delete/reorder/pagination/
revision watch, exactly-once control after retry, cancel/steer deadlines,
dead-letter/requeue idempotency.

Attachment and Parser: upload returns stable reference, resolve honors TTL,
backend failure retains reference, missing assets reported, ACL checked,
parser provenance attached, idempotent re-ingestion.

Memory: extraction bounded/leased/retried/idempotent, consolidation
singleton-fenced, recall respects ACL/limits/evidence, vector+lexical
degraded status, no raw transcripts/secrets/host paths, deletion does not
mutate canonical history.

Compaction: compaction node preserves metadata, branch history not silently
merged, resume from compaction equals baseline, compaction failure leaves
previous resume point usable, projection rebuildable from canonical events.

Agent Governance: parent authority not reusable as child grant, delegation
expiry enforced, MCP discovery not authorization, re-authorization before
execution, audit chain detects mutation, outbox acknowledgement idempotent.

## Security And Privacy

- Canonical thread events inherit Codex thread ACL and retention policy.
- Kogwistar graph reads apply ACL before projection or data access.
- Memory evidence is bounded and does not contain raw transcripts.
- Signed URLs and credentials are never persisted in graph metadata.
- External tool execution requires Kogwistar delegated authority and Codex
  sandbox or approval enforcement.
- kg-doc-parser output remains untrusted until schema/provenance/source-span
  checks pass.
- Embedding providers receive only authorized and bounded content.
- Diagnostic logs avoid raw prompts, credentials, and source payloads.

## Rollback

- Every cutover is workspace-scoped and feature-flagged.
- Legacy storage remains read-compatible until dual-write verification
  window closes.
- Rollback changes read authority; does not delete Kogwistar events.
- No destructive migration until canonical event stream verified and backed up.
- Failed projection rebuild falls back to canonical replay.

## Decision Summary

Replace Codex persistence, memory, attachments, graph topology, distributed
coordination, and external-action governance with Kogwistar-backed adapters,
while retaining Codex interaction, protocol, model, approval, sandbox, patch,
and worktree behavior. Implement incrementally under frozen contract gates,
with PostgreSQL as the initial shared authority and rollback to legacy
storage until parity is demonstrated.

