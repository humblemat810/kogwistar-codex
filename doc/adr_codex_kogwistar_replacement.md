# ADR-001: Kogwistar-Backed Codex Substrate Replacement

## Status

Proposed

## Date

2026-12-10

## Scope

This repository owns the integration between OpenAI Codex and the Kogwistar
family of repositories. It does not own Codex UI code, Kogwistar Core graph
semantics, Kogwistar Agent policy semantics, kg-doc-parser parsing semantics,
or LLM-Wiki product policy.

The decision replaces Codex-owned persistence, memory, attachment, workflow,
and distributed-worker substrate with reusable Kogwistar primitives behind
Codex-compatible contracts.

## Reference Baselines

The architecture decision was grounded against these repository revisions:

- OpenAI Codex: `openai/codex` at
  `a2919f476cdcabbff8b1c8d8388f7373e5e2ce4f`.
- Kogwistar Core: `c719c56fc3802de9781cbf8f13bf7fd1b68459b0`.
- Kogwistar Agent: `c9385da3f8069d0730bc667845f77cf3cdcc9f1e`.
- kg-doc-parser: `5cdba22521d8d7babcc81232c2aca90cd8a4772c`.
- Kogwistar LLM-Wiki: `1200610a1a71cd2c4151f5aac6e30c230ba13863`.

Contract tests must be re-pinned when these upstream revisions change.

## Context

Codex already defines useful storage-neutral boundaries:

- `ThreadStore` for canonical thread history and thread metadata.
- `AgentGraphStore` for parent/child agent topology.
- `QueueStore` for ordered, editable pending user submissions.
- `AttachmentStore` for durable or inline image and tool-audio references.
- `StateRuntime` for SQLite-backed runtime state, projects, goals, logs,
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

- Execution principal, delegated credential, capability, resource, and
  operation checks.
- Authority attenuation for child agents and external executors.
- Governed MCP and external-process execution.
- Steer, cancel, and run-control messages.
- Immutable provenance decisions, audit hash chains, and transactional audit
  outbox delivery.

Kogwistar Agent policy is not an OS sandbox. Codex sandbox and approval
checks remain mandatory. The composition is:

```text
Codex proposes action
  -> Kogwistar Agent authorizes delegated action
  -> Codex executes inside its local sandbox
  -> Kogwistar Agent records result and provenance
```

### LLM-Wiki Becomes Authoritative For

- Project-memory capture, validation, recall, review, and lifecycle.
- Evidence-backed document and multimodal memory projections.
- Maintenance workflows that discover, revalidate, and refresh derived
  knowledge.
- Human-facing memory review and conflict handling.

### kg-doc-parser Becomes Authoritative For

- Durable ingestion of documents and attachments.
- OCR preparation and provider execution.
- Page-index and recursive layerwise parsing.
- Parser provenance, source spans, page candidates, and graph import
  artifacts.

kg-doc-parser does not replace Codex file search, tree-sitter parsing, shell
reads, or interactive source-code navigation.

## Replacement Matrix

| Codex primitive | Replacement | Disposition |
| --- | --- | --- |
| `ThreadStore` | `KogwistarThreadStore` over Core canonical events and named projections | Replace through a native Rust adapter. |
| `AgentGraphStore` | `KogwistarAgentGraphStore` over thread nodes and spawn edges | Replace through a native Rust adapter. |
| `StateRuntime` | Canonical events, checkpointed named projections, Core workflow state, and Codex compatibility projections | Replace by contract; split app-only state from graph truth. |
| `QueueStore` | Named ordered pending-input queue | Replace through a distinct logical queue contract. |
| Memory Phase 1 | LLM-Wiki rollout-to-memory projector and extraction workflow | Replace after automatic extraction parity is proven. |
| Memory Phase 2 | LLM-Wiki consolidation and maintenance workflow | Replace after singleton consolidation and export parity are proven. |
| Memory read injection | Codex `MemoryProvider` backed by LLM-Wiki recall | Replace through a native adapter; MCP remains a tool boundary. |
| `AttachmentStore` | Content-addressed asset adapter over Kogwistar multimodal references | Replace through an adapter that preserves TTL and failure semantics. |
| Compaction projection | Codex-owned compaction node projected into the conversation graph | Store in Kogwistar; retain Codex compaction algorithm. |
| Agent control | Kogwistar Agent `ControlItem` and Core-backed control queue | Replace with an adapter preserving Codex interruption semantics. |
| External tool authority | Kogwistar Agent runtime, policy broker, delegated credentials, and executor | Compose with Codex tool and sandbox layers. |
| Agent orchestration | Kogwistar Agent orchestrator over Core `WorkflowRuntime` | Optional later phase; not required for storage cutover. |
| Skill and MCP discovery | Kogwistar durable catalog plus existing Codex loaders | Project into Kogwistar; keep Codex execution. |
| Model client and streaming | Codex model client | Keep. |
| Compaction algorithm | Codex remote or local compaction | Keep. |
| Sandbox, approvals, worktrees, patching | Codex execution stack | Keep. |

## Canonical Event Model

Every durable Codex mutation becomes an immutable event before it becomes a
graph projection.

Required event fields:

- `event_id`
- `workspace_id`
- `thread_id`
- `ordinal`
- `kind`
- `schema_version`
- `base_revision`
- `payload`
- `created_at`
- `principal_id`
- `idempotency_key`
- `correlation_id`
- `causation_id`

Rules:

- `ordinal` is strictly monotonic within a thread.
- `base_revision` identifies the state revision against which the mutation
  was proposed.
- `payload` preserves the canonical Codex value. A `RolloutItem` must not be
  reduced to a summary before canonical persistence.
- A stale `base_revision` is rejected or explicitly rebased by a Codex-owned
  policy; it is never silently applied.
- Event IDs and idempotency keys are stable across retries.
- Event append and required metadata/outbox writes share one PostgreSQL
  transaction.
- Graph, vector, file, and summary projections are rebuildable and may lag
  canonical events.

## State Recovery

State recovery uses both checkpoints and deltas:

```text
checkpoint or compaction snapshot
  + subsequent canonical events / state updates
  = recovered state
```

Kogwistar already supports the two required patterns:

- Workflow replay loads the nearest checkpoint and reapplies later
  `state_update` deltas.
- Checkpointed named projections resume from `last_materialized_seq + 1`,
  apply new events, and publish the next snapshot with compare-and-swap.

The Codex adapter must add:

- A `codex.thread.v1` projection schema.
- A `codex.state.v1` projection schema.
- Snapshot schema migration rules.
- Rebuild-from-event behavior when a projection schema is incompatible.
- A projection conflict error that prevents an older writer from publishing.

Canonical event replay and graph replay are separate recovery modes. A
recovered graph projection must not be accepted as proof that canonical
Codex history was recovered.

## Queue Separation

The integration uses distinct logical queue scopes even when they share one
PostgreSQL metastore.

| Logical scope | Purpose | Mutation model |
| --- | --- | --- |
| `codex:pending-input:<thread_id>` | Editable user submissions awaiting a turn | Enqueue, update, delete, reorder, paginate, revision watch. |
| `agent-event-controls:run:<run_id>` | Accepted steer, cancel, and queue controls | Append, claim, acknowledge, requeue, dead-letter. |
| `codex:memory-extract:<workspace_id>` | Per-rollout memory extraction | Leased, retryable, idempotent background work. |
| `codex:memory-consolidate:<workspace_id>` | Serialized workspace memory consolidation | Singleton lease, fencing, idempotent publication. |
| `codex:projection:<namespace>` | Graph, vector, and parser projection work | Leased, revision-gated, retryable background work. |

The ordinary run-scoped inbox is sufficient for events that have already
been accepted by the runtime. It is not a replacement for Codex
`QueueStore`, because the latter requires editable ordered state and change
notifications.

## Pending Input Queue Contract

The `KogwistarQueueStore` adapter must implement Codex's observable contract:

- Stable revision that changes when another connection mutates the queue.
- Changed thread IDs and revisions after a supplied revision.
- Enqueue with an item ID and payload.
- Ordered page reads.
- Update and delete by item ID.
- Atomic reorder where the supplied IDs are exactly one permutation of the
  current queue.
- Durable acknowledgement when the user submission enters canonical thread
  history.

Pending-input rows are not canonical history until appended. A crash may
therefore leave a pending item and a canonical event temporarily duplicated;
the idempotency key resolves this during reconciliation.

## Agent Topology

Threads and spawned agents become first-class graph objects.

Required node kinds:

- `codex.thread`
- `codex.agent`
- `codex.turn`
- `codex.item`
- `codex.tool_call`
- `codex.attachment`
- `codex.compaction`
- `codex.memory`
- `codex.document`
- `codex.source_span`

Required edge kinds include:

- `spawned`
- `contains`
- `precedes`
- `produced`
- `calls`
- `attaches_to`
- `derived_from`
- `supports`
- `supersedes`
- `compacts`
- `resume_after`

`AgentGraphStore` compatibility requires:

- A child has at most one persisted parent.
- Upsert replaces the directional parent/child edge.
- Missing children are successful no-op status updates.
- Child and descendant lists are stably ordered.
- Status filtering applies to every traversed edge, not only the returned
  node.
- An edge may be published before the child node exists.

The graph representation may be richer than Codex's current topology, but
the adapter must preserve Codex's observable topology semantics.

## Attachment And Multimodal Model

Kogwistar multimodal references are the replacement substrate for Codex
attachments.

`KogwistarAttachmentStore` must map:

- `upload` to external asset persistence plus a graph attachment node.
- `resolve` to stable metadata and, when requested, a fresh URL.
- `is_resolvable` to an authorized asset-resolution check.

Required attachment metadata:

- Stable file ID.
- MIME type and byte length.
- Content digest.
- Image dimensions or audio duration when applicable.
- Workspace, thread, namespace, and principal ownership.
- Ephemeral or durable lifecycle.
- External source or content reference.
- Parser and embedding projection status.

Rules:

- Binary bytes do not become PostgreSQL graph payloads.
- Durable signed URLs are not stored; a fresh URL is generated during
  `resolve`.
- External references are stable IDs or locators, not expiring secrets.
- ACL is checked before resolving bytes or metadata.
- Backend errors retain the reference. Only a confirmed missing file makes a
  reference unresolvable.
- Parser execution happens asynchronously after durable upload.
- Multimodal source units may point to documents, external systems, video
  manifests, or other immutable source revisions.

kg-doc-parser consumes the attachment through a stable source revision and
returns grounded spans and graph artifacts. Re-ingestion of the same source
revision is idempotent.

## Memory Replacement

Codex memory has two independent responsibilities:

1. Canonical conversation and tool history.
2. Derived semantic memory for future sessions.

Kogwistar replaces only the second responsibility with LLM-Wiki memory
projections. Canonical history remains in Codex thread events.

### Extraction

For each eligible rollout, a leased worker:

1. Reads bounded eligible canonical events.
2. Filters to memory-relevant items.
3. Sends bounded context to the configured provider.
4. Requires structured memory records with evidence references.
5. Redacts secret-like content.
6. Writes LLM-Wiki memory nodes and support edges.
7. Stores the extraction result and source fingerprint for idempotency.

### Consolidation

A workspace-scoped singleton lease:

1. Selects eligible extracted memories by usage, freshness, and policy.
2. Detects conflicts, supersessions, and stale records.
3. Produces reviewable memory projections and export artifacts.
4. Commits with a fencing token.
5. Never rewrites canonical thread history.

### Recall

The memory adapter must support:

- Lexical and vector-backed retrieval.
- Evidence and source-revision filters.
- ACL filtering before records reach the caller.
- Bounded result count and payload size.
- Citation parsing and usage telemetry.
- Degraded status when embeddings or the provider are unavailable.

The current LLM-Wiki `MemoryService.recall` implementation is lexical. A
vector-backed recall path is required before memory cutover can be declared
complete.

### Memory Safety

- Memory records never contain raw transcripts.
- Repository evidence requires a relative path, commit revision, content
  hash, and bounded line range.
- Host paths, credentials, bearer tokens, and secret-like content are
  rejected.
- Inferred records are labeled and can be excluded.
- Exported `MEMORY.md` or equivalent files are projections, not authority.
- Memory deletion never deletes canonical rollout events.

## Compaction As A Backbone Node

Compaction is a Codex-owned domain projection stored in the Kogwistar
conversation graph. It is not a Kogwistar Core graph-model change.

`CodexCompactionNode` contains at least:

- `schema_version`
- `thread_id`
- `cutoff_ordinal`
- `history_version`
- `model_slug`
- `compaction_hash`
- `source_event_range`
- `token_accounting`
- `summary_payload` or `summary_payload_ref`
- `created_at`

Required relationships:

- `compacts` from the compaction node to the covered conversation items.
- `derived_from` to the preceding checkpoint or compaction node.
- `resume_after` to the next event that continues after the cutoff.
- `supersedes` only when a compaction explicitly replaces an earlier
  compaction projection.

The raw rollout items remain canonical. Compaction is a recoverable snapshot
and a context-resume boundary, never destructive history.

For Rust, the integration defines a Codex-owned serializable domain struct or
newtype that implements the graph projection contract. It does not subclass
or modify Kogwistar Core node classes.

## Node, Edge, And Embedding Guarantee

Kogwistar Core supports optional embeddings on both nodes and edges and
supports edge-to-edge endpoints. The integration applies that guarantee as
follows:

- Every durable Codex domain object has a stable graph identity.
- Every meaningful relationship has a stable edge identity.
- Edge-to-edge relationships remain edge-to-edge and are not flattened into
  node pairs.
- Binary or oversized payloads remain external references.
- Embeddings are optional per object and generated asynchronously.
- A projection is promoted only after its source revision still matches.
- Missing or unavailable embeddings degrade retrieval but never invalidate
  canonical state.

The guarantee is that every representable object is embeddable, not that
every event is synchronously embedded.

## Distributed Execution

PostgreSQL provides shared durable coordination. It does not by itself make
Codex distributed, so the adapters must prove the following:

- Ordered canonical appends for one thread.
- Atomic append of history and required metadata.
- Writer ownership or fencing for an active live thread.
- Idempotent event and projection writes.
- Lease expiry, claim tokens, retry backoff, and takeover limits for jobs.
- Compare-and-swap for snapshots and materialized projections.
- Stable ordering for pending-input queues.
- Singleton fencing for workspace memory consolidation.
- Revalidation of ACL, delegation, and credentials at execution time.
- Recovery after worker crash, database reconnect, and network partition.

Delivery semantics are at-least-once with idempotent convergence. The system
does not claim exactly-once execution or distributed two-phase commit.

External asset writes and graph projections cannot share one atomic
transaction. They use immutable references, staging state, revision gates,
and idempotent repair.

## Kogwistar Agent Integration

The first integration slice composes Kogwistar Agent with Codex without
replacing Codex orchestration.

### Governed External Execution

Codex tool proposals are treated as untrusted. Before dispatch:

1. Bind the action to principal, capability, resource, and operation.
2. Require a delegated child credential for external execution.
3. Re-authorize at the executor boundary.
4. Execute inside the Codex sandbox or approved external executor.
5. Record the result digest, provenance event, and audit outbox item.

Provider discovery, MCP discovery, and model output are never treated as
authorization.

### Control

Codex steer, cancel, interrupt, and queue operations map to Kogwistar Agent
control items backed by the Core lane contract. The adapter must preserve
Codex timing and cancellation guarantees. A claimed control item is not
complete until its effect is durable.

### Optional Orchestrator

A later phase may run the Codex model provider behind the Kogwistar Agent
orchestrator and Core `WorkflowRuntime`. This requires an explicit adapter
for Codex protocol events, tool calls, approvals, and history replay. It is
not a prerequisite for the storage and memory cutover.

## Required Integration Components

This repository will contain:

- `KogwistarThreadStore`: Codex `ThreadStore` implementation.
- `KogwistarAgentGraphStore`: Codex `AgentGraphStore` implementation.
- `KogwistarQueueStore`: Codex editable pending-input queue implementation.
- `KogwistarAttachmentStore`: Codex attachment implementation over external
  assets and multimodal references.
- `CodexEventProjector`: canonical Codex event to Kogwistar graph projection.
- `CodexMemoryProvider`: native memory read/injection adapter over
  LLM-Wiki.
- `CodexMemoryExtractor`: per-rollout memory extraction workflow.
- `CodexMemoryConsolidator`: workspace-scoped consolidation workflow.
- `CodexCompactionProjection`: compaction node and edge projector.
- `KogwistarGovernedExecutor`: Codex-to-Kogwistar Agent execution bridge.
- `KogwistarWorkflowBridge`: optional later Codex orchestration adapter.

Adapter crates SHOULD use Rust directly for Codex hot paths. MCP and HTTP are
optional product boundaries, not the canonical thread-storage path.

## Migration Phases

### Phase 0 - Contract Freeze

- Enumerate every Codex trait and observable behavior used by this
  integration.
- Freeze the exact contract-test selectors and reference revisions.
- Record baseline behavior for local JSONL/SQLite, in-memory, and PostgreSQL
  modes.
- Define event, projection, queue, attachment, memory, and compaction schema
  versions.

**Exit gate:** the replacement contract is executable and reviewed before
implementation changes begin.

### Phase 1 - Canonical Storage Kernel

- Implement canonical Codex event append and replay.
- Implement `KogwistarThreadStore`.
- Implement thread and agent graph projections.
- Implement checkpointed state projection and rebuild.
- Dual-write to legacy and Kogwistar stores without changing read behavior.

**Exit gate:** canonical history, resume, fork, revert, metadata, ordering,
and pagination are equivalent under the frozen contract.

### Phase 2 - Distributed State And Queues

- Move canonical storage to PostgreSQL.
- Implement named pending-input queues and revision watches.
- Implement run control through Kogwistar Agent/Core lane messages.
- Prove crash recovery, fencing, and concurrent-worker behavior.

**Exit gate:** live PostgreSQL tests pass with multiple workers and no
duplicate canonical appends or stale snapshot publication.

### Phase 3 - Attachments And Document Ingestion

- Implement `KogwistarAttachmentStore`.
- Connect external asset resolution to Kogwistar multimodal references.
- Run kg-doc-parser ingestion as leased background work.
- Publish grounded document, span, and parser provenance projections.

**Exit gate:** upload, resolve, missing-file, expiry, ACL, OCR, parser
retry, and idempotent re-ingestion contracts pass.

### Phase 4 - Memory And Compaction

- Implement rollout extraction and LLM-Wiki memory writes.
- Implement workspace consolidation and review.
- Add vector-backed memory recall and Codex injection.
- Implement compaction nodes, edges, and recovery.

**Exit gate:** memory never replaces canonical history, all memory records
remain evidence-backed and ACL-scoped, and compaction recovery matches the
Codex baseline.

### Phase 5 - Governed Agent Execution

- Compose Kogwistar Agent policy, delegation, credentials, audit, and
  external execution with Codex tools and sandbox.
- Publish provenance to Kogwistar graph and outbox projections.

**Exit gate:** no external action executes without current delegated
authority, and every result has an auditable provenance record.

### Phase 6 - Optional Orchestration Replacement

- Evaluate replacing Codex session/turn orchestration with Kogwistar Agent
  and Core workflow execution.
- Keep behind a separate feature flag and rollback path.

**Exit gate:** protocol, approval, compaction, tool, memory, and recovery
parity are proven independently of Phases 1-5.

## Verification Gates

Each phase uses a frozen test batch. The denominator is not expanded after
implementation begins except for a reproduced regression or an approved
contract change.

### Storage And State

- Exact raw rollout item round-trip.
- Strict per-thread ordinal allocation.
- Resume, fork, revert, archive, metadata update, and search equivalence.
- Checkpoint plus delta recovery equals full replay.
- Snapshot CAS rejects stale writers.
- Projection rebuild produces the same deterministic graph.
- Concurrent append and worker-crash tests pass against PostgreSQL.

### Queue And Control

- Pending-input enqueue, update, delete, reorder, pagination, and revision
  watch.
- Accepted control event is applied exactly once after retry.
- Cancel and steer deadlines match the Codex baseline.
- Dead-letter and requeue preserve idempotency.

### Attachment And Parser

- Upload returns inline or stable external reference.
- Resolve honors TTL without persisting expiring URLs.
- Backend failure retains a potentially valid reference.
- Confirmed missing assets are reported as missing.
- ACL is checked before bytes and metadata leave the backend.
- OCR, page-index, and layerwise parser provenance remains attached to the
  source revision.
- Repeated parser dispatch is idempotent.

### Memory

- Phase 1 extraction is bounded, leased, retried, and idempotent.
- Phase 2 consolidation is singleton-fenced per workspace.
- Recall respects workspace, namespace, ACL, evidence, and result limits.
- Vector and lexical recall both identify degraded status correctly.
- Memory records contain no raw transcript, secret, or host path.
- Memory deletion does not mutate canonical history.

### Compaction

- Compaction node preserves cutoff, history version, model, and hash.
- Branch history is never silently merged.
- Resume from compaction plus later events equals the Codex baseline.
- Compaction failure leaves the previous valid resume point usable.
- Compaction projection can be rebuilt from canonical events.

### Agent Governance

- Parent authority cannot be reused as a child grant.
- Capability attenuation and delegation expiry are enforced.
- MCP discovery is not authorization.
- Every external action is re-authorized before execution.
- Audit chain detects mutation and outbox acknowledgement is idempotent.

## Security And Privacy

- Canonical thread events inherit Codex thread ACL and retention policy.
- Kogwistar graph reads apply ACL before projection or data access.
- Memory evidence is bounded and does not contain raw transcripts.
- Signed URLs and credentials are never persisted in graph metadata.
- External tool execution requires both Kogwistar delegated authority and
  Codex sandbox or approval enforcement.
- kg-doc-parser output remains untrusted until its schema, provenance, and
  source-span checks pass.
- Embedding providers receive only authorized and bounded content.
- Diagnostic logs avoid raw prompts, credentials, and source payloads.
- Database and object-store backups have explicit retention and encryption
  ownership.

## Rollback

- Every cutover is workspace-scoped and feature-flagged.
- Legacy storage remains read-compatible until the dual-write verification
  window closes.
- A rollback changes the read authority; it does not delete Kogwistar events.
- No destructive migration occurs until the canonical event stream has been
  verified and backed up.
- A failed projection rebuild falls back to canonical replay, not to an
  incomplete graph snapshot.

## Alternatives Considered

### Rewrite Codex As A Kogwistar Application

Rejected for the first migration. It would discard protocol compatibility,
approval behavior, sandbox maturity, and client integrations before the
durable contracts were proven.

### Use MCP For Canonical Persistence

Rejected. MCP is useful for capabilities and memory tools, but it adds an RPC
boundary to a latency-sensitive, strongly ordered persistence path.

### Replace Canonical History With LLM-Wiki Memory

Rejected. Semantic memory is lossy, independently authorized, and may omit
records. It cannot replace exact turn, tool, approval, or compaction history.

### Reuse The Normal Inbox For Pending Input

Rejected. The normal inbox is an accepted-event delivery mechanism, not an
editable ordered user-submission queue.

### Use kg-doc-parser For All Codex File Reads

Rejected. Interactive source navigation needs Codex file search,
tree-sitter, and shell tools. kg-doc-parser is for durable document
ingestion and knowledge extraction.

### Embed Every Event Synchronously

Rejected. It couples correctness to provider availability and increases
latency. Canonical events remain authoritative; embeddings are revision-gated
projections.

## Consequences

### Positive

- One durable graph authority for threads, agents, tools, documents, memory,
  and workflows.
- Shared PostgreSQL coordination for multiple workers and workspaces.
- Deterministic recovery from events, checkpoints, and compaction snapshots.
- Node, edge, hyperedge, and edge-to-edge embedding capability.
- Delegated authority and auditable external execution.
- Reuse of kg-doc-parser and LLM-Wiki instead of duplicate local subsystems.
- Codex clients retain their existing interaction and protocol behavior.

### Negative

- The integration must implement large Codex storage contracts exactly.
- Dual-write and migration increase temporary operational complexity.
- PostgreSQL becomes a critical dependency for distributed operation.
- Two projection layers exist: canonical events and graph projections.
- Memory parity requires new automatic extraction, consolidation, and vector
  recall behavior.
- The optional orchestration replacement remains a later, separate risk.

## Open Questions

- Should the initial adapter link Kogwistar Rust crates directly or use a
  dedicated Kogwistar storage service while preserving one trait contract?
- Which object store is authoritative for attachments in the first
  distributed deployment?
- What exact retention and encryption policy applies to canonical Codex
  events versus derived memory?
- Which Codex state fields remain app-only compatibility projections rather
  than graph objects?
- Should compaction summaries be stored inline, externally, or both?
- What latency and recovery budgets define the Phase 1 exit gate?
- Which MCP server compatibility versions must be tested in addition to the
  current Codex MCP surface?

## Source Anchors

### Codex

- `codex-rs/thread-store/README.md`
- `codex-rs/thread-store/src/store.rs`
- `codex-rs/thread-store/src/queue_store.rs`
- `codex-rs/agent-graph-store/src/store.rs`
- `codex-rs/state/src/lib.rs`
- `codex-rs/rollout/src/lib.rs`
- `codex-rs/memories/README.md`
- `codex-rs/memories/write/src/start.rs`
- `codex-rs/attachment-store/src/lib.rs`
- `codex-rs/core/src/session/async_compaction.rs`

### Kogwistar

- Core canonical event folding:
  `kogwistar/kogwistar/engine_core/canonical_events.py`.
- Core workflow replay:
  `kogwistar/kogwistar/runtime/replay.py`.
- Core checkpointed projection:
  `kogwistar/kogwistar/runtime/checkpointed_projection.py`.
- Core graph models and edge-to-edge endpoints:
  `kogwistar/kogwistar/engine_core/models.py`.
- Core multimodal contracts:
  `kogwistar/kogwistar/engine_core/multimodal.py`.
- Core PostgreSQL job claiming:
  `kogwistar/kogwistar/engine_core/engine_postgres_meta.py`.
- Agent governance and external execution:
  `kogwistar-agent/src/kogwistar_agent/runtime.py`.
- Agent control:
  `kogwistar-agent/src/kogwistar_agent/control.py`.
- Agent audit and outbox:
  `kogwistar-agent/src/kogwistar_agent/audit.py`.
- LLM-Wiki memory:
  `src/kogwistar_llm_wiki/memory/service.py`.
- LLM-Wiki multimodal sources:
  `src/kogwistar_llm_wiki/embeddings/multimodal_sources.py`.
- kg-doc-parser dispatch:
  `kg_doc_parser/workflow_ingest/parsing.py`.

## Decision Summary

Replace Codex persistence, memory, attachments, graph topology, distributed
coordination, and external-action governance with Kogwistar-backed adapters,
while retaining Codex interaction, protocol, model, approval, sandbox, patch,
and worktree behavior. Implement the replacement incrementally under frozen
contract gates, with PostgreSQL as the initial shared authority and rollback
to legacy storage until parity is demonstrated.
