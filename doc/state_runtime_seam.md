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

- Legacy log-database reads, scheduler ownership, and the other concrete
  `StateRuntime` surfaces.
- A real Codex call-boundary facade with an end-to-end consumer, rather than an
  adapter-only claim of completed `StateRuntime` replacement.
