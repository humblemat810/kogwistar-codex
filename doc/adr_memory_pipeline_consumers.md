# ADR-002: In-Process Memory Pipeline Consumers

## Status

Accepted

## Date

2026-12-11

## Scope

This ADR designs the real in-process consumers for the Kogwistar memory
startup pipeline: the stage-1 extractor, the stage-2 consolidation agent, the
memory workspace, the rate-limit guard, and the binary-level wiring that spawns
the pipeline. It does not own the `StateRuntime` call-boundary substitution
(blocked, see Boundaries), the full Codex turn end-to-end (CODEX-08), or the
Kogwistar Core/Agent/LLM-Wiki implementations, which live in their own
repositories.

It supersedes the injected fake surfaces used by the contract tests
(`Stage1Extractor`, `Phase2AgentRunner`, `Phase2Workspace`, `RateLimitGuard`)
for production use, while keeping those traits as the seam.

## Reference Baselines

- `doc/state_runtime_seam.md` — the implemented orchestration slices and the
  `MemoryStartupPipeline::run_once`/`spawn` ordering.
- `doc/adr_codex_kogwistar_replacement.md` (ADR-001) — substrate authority
  boundaries.
- `doc/core_write_through_experiment.md` — real Codex `ThreadManager` turn with
  Kogwistar stores (write path, verified).
- `doc/live_memory_experiment.md` — real Codex CLI to MCP to Kogwistar
  retrieval (read path, verified).
- Vendor baselines: `codex-rs/memories/write/src/phase1.rs` (`job::run`,
  `sample`, empty-raw rule), `runtime.rs` (`provider()`,
  `stage_one_request_context`, `spawn_consolidation_agent`),
  `codex-rs/model-provider/src/provider.rs` (`ModelProvider`), and
  `codex-rs/core/src/existing_call.rs` (`auth_provider_from_auth`).

## Context

The startup pipeline orchestration is complete and CI-verified: gate skip,
prune-before-quota, fail-open rate-limit guard, one stage-1 batch, one stage-2
attempt, and a `spawn` entry point. Every collaborator is currently an injected
fake in contract tests. Production needs real collaborators:

- The vendor stage-1 `sample` reads a rollout file (`rollout_path`, `cwd`,
  `git_branch`), builds a `StageOneRequestContext`, and calls the model,
  returning `StageOneOutput { raw_memory, rollout_summary, rollout_slug }`.
- The vendor consolidation agent is heavyweight: `spawn_consolidation_agent`
  starts a real internal Codex thread
  (`SessionSource::Internal(MemoryConsolidation)`) through the `ThreadManager`
  and runs a turn.
- `ModelProvider` is a `Debug + Send + Sync` trait with
  `memory_extraction_preferred_model()` and `memory_consolidation_preferred_model()`
  hooks, and is built from auth via `auth_provider_from_auth`.
- `StateRuntime`/`MemoryStore` are concrete structs, not traits (see Boundaries).

Crucially, the real extractor and agent do **not** need the vendor `MemoryStore`:
they read rollouts, call the `ModelProvider`, and persist through the existing
`KogwistarMemoryJobs` surfaces (`mark_stage1_job_succeeded`,
`mark_global_phase2_job_succeeded`, and the workspace diff). The blocked
`StateRuntime` boundary therefore does not gate this work.

## Decision

Implement the following surfaces behind the existing seam traits, each bound to
vendor or Kogwistar primitives:

1. **`RolloutStage1Extractor` implements `Stage1Extractor`.** Reads the claimed
   thread's rollout JSONL (via the `codex-rollout` dependency), builds the
   stage-1 request, calls `ModelProvider` using
   `memory_extraction_preferred_model()`, and parses the response into
   `Stage1Extraction`. A malformed or unreadable rollout surfaces as an
   extractor `Err` (the worker records the failure path); an empty
   `rollout_summary` or `Some("")` raw memory flows into the worker's existing
   no-output rule. No persistence inside the extractor; the worker owns that.
2. **`ConsolidationAgentRunner` implements `Phase2AgentRunner`**, in two
   bindings:
   - **Lightweight (library default):** a direct `ModelProvider` call using
     `memory_consolidation_preferred_model()` over the selected stage-1
     outputs, writing consolidated memory into the workspace and returning
     `Phase2AgentStatus::Completed`. This is testable provider-free and is the
     bounded default.
   - **Vendor-faithful (binary/E2E milestone):** spawn a real internal Codex
     consolidation thread through the binary's `ThreadManager`, mirroring
     `spawn_consolidation_agent`. This requires the binary's `ThreadManager` and
     `Config`, so it lands with the binary wiring / CODEX-08 E2E, not the
     library slice.
3. **`GitMemoryWorkspace` implements `Phase2Workspace`.** A git baseline
   repository for memories (`prepare`, `sync_inputs`, `write_diff`,
   `validate_artifacts`, `reset_baseline`). Git access is kept behind a small
   internal trait so orchestration tests keep the existing fake and the real
   workspace is exercised by temp-repo integration tests.
4. **`BackendRateLimitGuard` implements `RateLimitGuard`.** Calls the backend
   rate-limit snapshot when a codex-backend auth context is present; returns
   `Err` (fail-open through the orchestrator) otherwise or on backend error,
   mirroring the vendor `unwrap_or(true)`.
5. **Binary wiring.** `src/bin/kogwistar_codex.rs` constructs the collaborators
   — including the auth-bound `ModelModelProviderClient` over
   `create_model_provider` — from its `Config`/auth and the existing
   `KogwistarBackend`, and spawns `MemoryStartupPipeline::spawn()` at startup
   when the memory feature is enabled and the session is eligible. The
   pipeline's returned outcome is logged (the vendor warns only; this seam
   reports).

## Seam Deviations (as implemented)

The implementation keeps the seam traits above but deviates from the vendor
bindings in four bounded ways, recorded so the E2E milestone does not mistake
them for parity gaps:

1. **`MemoryCompletionClient` instead of direct `ModelProvider`.** The vendor
   `ModelProvider` carries authentication, account, and API-provider context
   built from session auth (`auth_provider_from_auth`), which this library
   does not own. The consumers call a bounded
   `MemoryCompletionClient::complete(request)` seam (`model`,
   `system_prompt`, `input_text`), keeping extraction and consolidation
   provider-free. The binary wires the CODEX-08 auth-bound
   `ModelModelProviderClient`: it builds the provider with
   `create_model_provider(config.model_provider, Some(auth_manager))` and
   mirrors the vendor `MemoryStartupContext::stream_stage_one_prompt` loop
   (fresh `ThreadId` per completion, delta accumulation, output-item
   fallback, `Completed` stop), so claimed stage-1 jobs produce memories
   through the vendor `ModelProvider` path. One bounded deviation remains:
   the vendor labels detached memory requests with
   `CodexResponsesRequestKind::Memory` via `detached_memory_responses_metadata`,
   which requires a `ThreadManager` that does not exist when the startup
   pipeline runs; the client therefore uses the public
   `codex_core::test_support::responses_metadata` constructor with the `Turn`
   request kind. Completion semantics are unchanged; only the request label
   and the git-workspace/policy metadata enrichments differ. Model names
   still come from `Config.memories` (`extract_model`/`consolidation_model`),
   preserving the vendor configuration surface.
2. **`GitRunner` CLI instead of the gix bindings.** The vendor workspace uses
   `codex-git-utils` gix bindings; this implementation injects a small
   `GitRunner` trait with `SystemGitRunner` (git CLI), keeping the heavy
   dependency tree out of the gate image. Baseline commit, diff artifact, and
   reset semantics mirror the vendor flow; the temp-repo contract tests
   exercise the real runner.
3. **Injected `BackendRateLimitSource`.** The vendor guard fetches rate-limit
   snapshots through the codex-backend auth context; this seam injects the
   snapshot source because the backend client needs vendor auth plumbing this
   library does not own. With no source or no snapshot the guard returns
   `Err`, which the orchestrator still treats as fail-open, mirroring the
   vendor `unwrap_or(true)` outcome.
4. **Rollout path via thread-record metadata.** Instead of the `codex-rollout`
   parsing dependency, `StoreRolloutSource` reads the claimed thread's
   `rollout_path` from the thread record's `metadata_patch` in the graph
   store, and the extractor parses the JSONL minimally (a leading
   `session_meta` line, then `role: text` lines). A missing record or a
   malformed rollout surfaces as an extractor `Err` through the worker's
   existing failure path.

## Provider-Free Test Plan

The implementation slice freezes its complete selector batch before coding
(fixed-batch TDD); the candidate selectors below are proposed, not yet frozen:

- A fake `ModelProvider` returning canned extraction/consolidation responses —
  no network, no credentials.
- Rollout fixture JSONL files in a temp directory.
- A temp-directory git repository for `GitMemoryWorkspace` integration.

Candidate selectors:

- `rollout_extractor_reads_fixture_and_returns_extraction`
- `rollout_extractor_malformed_rollout_fails_job`
- `rollout_extractor_empty_summary_maps_to_no_output`
- `consolidation_agent_fake_provider_writes_memory_and_completes`
- `consolidation_agent_provider_error_fails_with_label`
- `git_workspace_prepare_sync_diff_validate_reset_roundtrip`
- `rate_limit_guard_fails_open_without_backend_auth`
- `binary_startup_wires_pipeline_and_skips_when_gate_closed`

The binary selector asserts wiring and gate-skip without invoking a model; the
real-model end-to-end remains a separate CODEX-08 milestone.
The frozen batch supersedes the candidate list above: 15 selectors in
`tests/memory_consumers_contract.rs` and 2 in `tests/memory_git_workspace_contract.rs`,
with exact selectors and results recorded in `doc/codex_replacement_tracklist.md`.
The CODEX-08 durable-history follow-up adds
`tests/codex_e2e_postgres_contract.rs::codex_thread_history_is_recoverable_after_binary_style_summary`;
it passes under Docker against `pgvector/pgvector:pg15`, and the same file passes
6/6. This proves the binary `kogwistar.history` summary helper and fresh
PostgreSQL-backed thread-history recovery. It is not evidence that the
vendor-faithful internal consolidation thread-spawn path is complete.

The CODEX-08 internal consolidation thread-spawn seam adds a bounded
`InternalConsolidationThreadRuntime` binding. The lightweight runner can accept
that runtime and, after the ownership heartbeat succeeds, hands off a
`ConsolidationThreadPrompt { memory_root }`; the production implementation owns
rendering the vendor prompt and starting a real `SessionSource::Internal(
InternalSessionSource::MemoryConsolidation)` thread. The frozen provider-free
batch is three memory-consumer selectors plus the existing phase-2 worker
failure-label selector with an internal-thread spawn-error case. Under Docker,
those focused selectors pass 3/3 and 1/1; the full relevant files pass 18/18 and
5/5. `cargo fmt --check` and host `cargo clippy -p kogwistar-codex --all-targets
-- -D warnings` are clean. This closes only the bounded seam and worker mapping;
the real vendor-faithful internal-thread E2E remains the open CODEX-08 milestone.

The following runtime slice replaces the placeholder-only lifecycle check with
`ThreadManagerInternalConsolidationThreadRuntime`. It uses the pinned public
`codex_memories_write::build_consolidation_prompt`, starts a thread with
`SessionSource::Internal(InternalSessionSource::MemoryConsolidation)` and
`ThreadSource::MemoryConsolidation`, submits the vendor prompt with the
`memory_consolidation` turn trigger, and shuts a started thread down before
removing it if spawn or submit fails. It does not acquire a workspace lock during
runtime construction.

The frozen provider-free runtime batch now has four selectors in
`tests/memory_consumers_contract.rs`: vendor source/prompt identity, the
vendor prompt builder for the requested root, cleanup after spawn or submit
failure, and shared workspace-lock exclusion/release. The lock selector was later
corrected to
`internal_consolidation_runtime_does_not_acquire_workspace_lock_before_worker_claim`
after reviewing the phase-2 worker's existing ownership and cleanup contract. The
RED baseline failed with `E0432` because the concrete runtime type did not exist.
Under Docker `rust:1.97.1-bookworm` on `codex-test-net`, the focused batch passed
4/4 and the full consumer file passed 22/22.

The CODEX-08 completion-ordering slice freezes two provider-free selectors in
`tests/memory_consumers_contract.rs`:
`internal_consolidation_agent_runner_waits_for_thread_completion` and
`internal_consolidation_agent_runner_spawn_error_propagates`. The first gates
the runtime's terminal-state wait and fails if the runner reports completion
immediately after spawn; the second proves a spawn error propagates instead of
becoming `Completed`. Under Docker `rust:1.97.1-bookworm` on `codex-test-net`,
the focused batch passed 2/2, `cargo test --test memory_consumers_contract`
passed 24/24, and `cargo test --test phase2_worker_contract` passed 5/5. Host
`cargo fmt --check` passed. The Docker image does not include Clippy, so the
independent host Clippy check is run separately before commit.
The repository-wide Docker `cargo test --all-targets` attempt did not reach the
test phase: linking an unrelated test binary failed with `ld terminated with
signal 7 [Bus error]`, and the subsequent rerun could not create its container
root because the Docker filesystem was full. The changed memory-consumer and
phase-2 contracts were re-verified as above.

The CODEX-08 concrete binary-selection slice freezes three provider-free
selectors before wiring changes:
`memory_startup_wiring_uses_injected_phase2_agent`,
`memory_startup_wiring_default_phase2_agent_remains_lightweight`, and
`internal_consolidation_runtime_does_not_acquire_workspace_lock_before_worker_claim`.
The first two started RED because `build_memory_startup_pipeline` had no injected
phase-2 runner parameter; the corrected lock selector failed until premature
runtime lock acquisition and its cleanup task were removed. After implementation,
the focused batch passed 3/3, `cargo test --test memory_consumers_contract` passed
26/26, and `cargo test --test phase2_worker_contract` passed 5/5 under Docker
`rust:1.97.1-bookworm` on `codex-test-net`. The binary now constructs
`ThreadManager` first and injects an `InternalConsolidationAgentRunner` backed by
`ThreadManagerInternalConsolidationThreadRuntime`. The default pipeline path
remains the lightweight in-process runner. The existing phase-2 worker remains
the sole owner of workspace preparation, workspace-lock acquisition, and cleanup;
constructing the runtime no longer prevents that owner from claiming the workspace
or causes startup to fall back when another process legitimately owns it.
`cargo fmt --check` and `cargo clippy --all-targets -- -D warnings` passed in the
same Docker image. This remains a binary-selection slice: the real internal Codex
thread-spawning consolidation turn still needs its provider-backed E2E proof.

## Definition Of Done

- Each surface implements its seam trait and passes its provider-free frozen
  batch, `cargo clippy --all-targets -D warnings` clean, and the full Docker
  gate (current 127-test batch plus the new selectors).
- The binary spawns the pipeline at startup; the provider-free wiring test
  passes.
- Commit per milestone; watch CI after each push.

## Boundaries And Blockers

- **`StateRuntime`/`MemoryStore` call boundary is BLOCKED-upstream.** They are
  concrete structs; the goal/memory tools and the vendor pipeline consume
  `Arc<StateRuntime>`/`MemoryStore` directly, and `ThreadManager::new` exposes no
  state parameter. Substituting `KogwistarStateFacade` requires a vendor
  signature change or an upstream trait, which this read-only vendor mirror
  cannot make. This mirrors the CODEX-12 (Windows PTY) blocker class. The
  extractor/agent in this ADR are unaffected because they persist through
  `KogwistarMemoryJobs`, not the vendor `MemoryStore`.
- **Vendor-faithful consolidation agent** (thread spawn) depends on the binary's
  `ThreadManager`/`Config` and lands with the binary/E2E milestone.
- **Git workspace** test strategy: real git is exercised by temp-repo
  integration tests; orchestration tests keep the injected fake.

## Decision Summary

Build real extractor/agent/workspace/guard collaborators behind the existing
seam traits, bind them to `ModelProvider` and the Kogwistar stores, and wire
them into the binary startup. Keep the `StateRuntime` call boundary
BLOCKED-upstream and the vendor-faithful thread-spawning agent for the E2E
milestone. Test provider-free first; freeze the selector batch before
implementation.
