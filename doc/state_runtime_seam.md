# State Runtime Integration Seam

## Current Constraint

Codex `codex_state::StateRuntime` is a concrete SQLite-backed runtime, not a
trait. It owns a concrete `GoalStore` and exposes `thread_goals() -> &GoalStore`.
Its initializer opens and migrates the SQLite databases directly.

The goal tools likewise accept `Arc<codex_state::StateRuntime>`. Consequently,
`KogwistarGoalStore` cannot be substituted through an existing trait injection
point. Replacing this surface requires either an upstream-compatible facade or
a Codex integration change at the call boundary. The vendored checkout is not
modified to hide this constraint.

## Implemented Slice

`KogwistarGoalStore` mirrors the current snapshot-oriented goal operations:

- Get and replace a thread goal snapshot.
- Insert and replace goals, apply partial updates, and enforce expected goal IDs.
- Pause and usage-limit active goals, and account in-flight usage through all
  Codex accounting modes.
- Read and update per-thread unread positions, compare client revisions, and
  dedupe terminal attention events without materializing missing threads.
- Create, update, move, list, and delete projects with idempotency keys, roots,
  recency-aware pagination, and thread assignment cleanup.
- Insert and query logs, evaluate filters, format feedback tails, and enforce
  per-thread and per-process retention through canonical append/prune events.
- Re-run the same pruning operation at startup or from an external scheduler;
  repeated maintenance is idempotent across thread and process partitions.
- Delete a goal while returning the previous snapshot.
- Preserve and clear continuation deferrals.
- Isolate event namespaces by workspace and thread.
- Read legacy feedback logs from a previous Codex log directory through an
  injected `LegacyFeedbackLogSource`; with no legacy source configured the
  query returns an empty vector instead of failing, matching upstream
  `StateRuntime` behavior when the legacy database does not exist.
- Own background log maintenance through `KogwistarLogMaintenance`: the
  scheduler repeatedly runs the same idempotent prune-and-rebuild pass that an
  operator can invoke manually, and `close` deterministically stops it. This
  replaces the concrete `SqliteReclamationWorker` lifecycle inside
  `StateRuntime` with an explicitly owned, testable task.
- Serve the concrete `StateRuntime` call boundary through
  `KogwistarStateFacade`: one facade exposes the thread, goal, read-state,
  project, and log surfaces over the same canonical Kogwistar event stream.
  Dropping the facade and rebuilding it over the same store recovers identical
  state, so a process restart needs no separate recovery path.
- Retain bounded guardian review feedback with the upstream size guard,
  per-thread record cap, and global record/byte budgets; retention is derived
  deterministically from the append-only event log.
- Persist remote-control enrollments under the upstream
  `(websocket_url, account_id, app_server_client_name)` key, including the
  empty-client-name key and the upsert conflict rule that updates server
  identity while preserving the stored enabled flag.
- Persist independently named thread sections with a synthesized, immutable
  pinned identity, cursor-paginated listings, and gap-based membership
  ordering: appends step by a fixed gap, inserts split midpoints, and
  exhausted dense ranks renumber before retrying once. Thread metadata reads
  resolve the live section identity instead of hardcoded placeholders.
- Run the stage-1 memory extraction job lifecycle: ownership-token claims
  with fresh-lease skipping, output and success-watermark up-to-date checks,
  retry backoff, a three-attempt budget that advanced input watermarks reset,
  and a cross-key running cap. Completions are ownership-guarded and output
  upserts never regress a newer source.
- Run the stage-1 startup-claims, usage recording, and retention pruning
  surfaces: idle enabled-thread scans with source filters and scan/claim caps,
  per-citation usage counts with last-usage stamps, and stalest-first pruning
  that preserves selection-flagged and fresh rows. The startup claim result is
  a deliberate seam deviation: it returns thread id, source update time, and an
  ownership token instead of the vendor's full `ThreadMetadata`.
 - Orchestrate the stage-1 extraction worker: one attempt claims startup jobs
   with the worker's idle-age and source filters, runs the extractor per claim,
   and finalizes each job through the ownership-guarded completion paths,
   including the vendor empty-raw rule (`Some("")` raw memory counts as a
   no-output success) and the retry-backoff failure path. The run summary
   reports claimed, with-output, no-output, and failed counts. Three deliberate
   seam deviations: the extractor is an injected `Stage1Extractor` trait instead
   of the vendor's `job::sample` rollout reader, claims are processed
   sequentially instead of the vendor's `buffer_unordered` fan-out, and
   extraction errors are propagated into the job failure record instead of
   being swallowed; the rate-limit guard and metrics reporting belong to the
   in-process consumer slice.
 - Orchestrate the startup memory pipeline in the vendor's order: skip
   ineligible sessions, prune stale stage-1 outputs before the quota check,
   consult the injected `RateLimitGuard` (errors fail open, mirroring the
   vendor `unwrap_or(true)`), then run one stage-1 extraction batch and one
   stage-2 consolidation attempt. `spawn` provides the vendor
   `start_memories_startup_task` background entry point and returns the outcome
   so the consumer can report failures. Three deliberate seam deviations: the
   gate flags (ephemeral, memory tool, non-root agent) are injected values
   instead of being read from `Config` and the provider auth context; the
   vendor's dual-write memory-version loop and on-disk layout seeding are
   omitted because the workspace is an injected trait; and the vendor's metrics
   counters are returned as outcome counts instead of emitted.
- Run the stage-2 pipeline data surfaces: phase-2 input selection ranks
  non-empty outputs of memory-enabled threads by usage count then in-window
  recency and returns the top rows thread-id ascending, the global stage-1
  output listing returns the newest non-empty outputs without the
  unused-window filter, polluted memory-mode marking flips the thread mode
  and re-enqueues consolidation when the output was in the last phase-2
  baseline, and memory clear tombstones every stage-1 output and both job
  pipelines while thread records survive. Two deliberate seam deviations: the
  vendor stores enabled, disabled, and polluted modes in the thread row,
  while this seam carries the polluted marker as thread-record metadata
  because `ThreadMetadataPatch` has no memory-mode field; and marking an
  already-polluted thread is a no-op instead of re-enqueueing consolidation.
- Run the stage-2 consolidation worker orchestration: one attempt claims the
  singleton job, prepares and syncs the workspace, writes the diff, runs the
  consolidation agent under a lease heartbeat, validates artifacts, confirms
  ownership before resetting the baseline, and finalizes the job with the
  vendor failure labels including the unowned-row recovery fallback. Losing
  ownership keeps the lease until expiry instead of failing the row. Two
  deliberate seam deviations: the workspace and agent are injected traits
  instead of the vendor's on-disk git baseline and spawned `codex_core`
  thread, and one call runs a single attempt instead of the vendor's
  background interval loop.

Each mutation appends a canonical `EntityEvent` and advances a named projection
checkpoint through compare-and-swap. Recovery reads the checkpoint, replays only
the later events, and produces the same state as a full event replay. A stale or
missing checkpoint therefore does not become a second source of truth.

## Evidence

- `tests/goal_store_contract.rs::goal_snapshot_checkpoint_delta_matches_full_replay`
  forces a stale checkpoint and verifies checkpoint-plus-delta equals full replay.
- `tests/goal_store_contract.rs::goal_delete_deferral_and_workspace_isolation_survive_replay`
  verifies delete, deferral, and workspace isolation.

## Remaining Work

- The stage-2 consolidation worker orchestration is available as
  `Phase2Worker::run_once` with injected `Phase2Workspace` and
  `Phase2AgentRunner` traits instead of the vendor's on-disk git baseline and
  spawned `codex_core` thread, and as a single attempt instead of the
  vendor's background `tokio::spawn` interval loop; the real spawn loop and
  workspace implementation belong to the in-process consumer slice.
  The stage-1 extraction worker (`Phase1Worker::run_once`) is likewise a single
  attempt without the vendor's startup spawn loop, rate-limit guard, or
  metrics reporting; those also belong to the in-process consumer slice.
  The startup pipeline orchestrator (`MemoryStartupPipeline::run_once`/`spawn`)
  now supplies that ordering, guard, and entry point, and the real in-process
  consumers landed per `doc/adr_memory_pipeline_consumers.md`: the rollout
  stage-1 extractor, the lightweight consolidation agent, the git-baseline
  workspace, the backend rate-limit guard, and the binary startup wiring
  through the `MemoryCompletionClient`, `RolloutSource`,
  `BackendRateLimitSource`, and `GitRunner` seams. The facade-level
  `StateRuntime` call boundary remains open, and the auth-bound model provider
  client plus the vendor-faithful thread-spawning agent remain for the
  CODEX-08 E2E milestone.
- The remaining concrete `StateRuntime` surfaces that are still out of scope
  for this seam: recovery helpers.
- An in-process Codex consumer that drives `KogwistarStateFacade` through a
  real turn, rather than direct contract tests of the facade surfaces.
