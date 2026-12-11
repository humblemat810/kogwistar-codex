# Kogwistar Codex Integration

Kogwistar-backed Codex substrate replacement adapters implementing
[ADR-001](doc/adr_codex_kogwistar_replacement.md).

## Architecture

Strangler architecture: keep Codex as the interaction shell, replace
persistence, memory, attachments, graph topology, distributed
coordination, and external-action governance with Kogwistar-backed adapters.

## Implementation Phases

| Phase | Component | Status |
|-------|-----------|--------|
| 0 | Contract Freeze - trait definitions, frozen test selectors | Complete |
| 1 | Storage Kernel - ThreadStore, AgentGraphStore, StateRuntime | Complete |
| 2 | Distributed Queues - KogwistarQueueStore | Complete |
| 3 | Attachments and Parser - AttachmentStore, ParserAdapter | Complete |
| 4 | Memory and Compaction - MemoryAdapter, CompactionAdapter | Complete |
| 5 | Governed Agent Execution - AgentGovernanceAdapter | Complete |
| 6 | Optional Orchestration Replacement - FeatureFlags, Evaluator | Complete |

## Adapters

- KogwistarThreadStore - canonical thread history with strict ordinal
- KogwistarAgentGraphStore - agent topology graph (node/edge)
- CheckpointedStateRuntime - checkpointed named projections with CAS
- KogwistarQueueStore - editable pending-input queues with revision gating
- KogwistarAttachmentStore - stable attachment references with TTL + ACL
- KogwistarParserAdapter - idempotent document parsing with provenance
- KogwistarMemoryAdapter - extraction/consolidation/recall with ACL
- KogwistarCompactionAdapter - compaction nodes and graph edges
- KogwistarAgentGovernanceAdapter - delegated credentials, audit, outbox

## Feature Flags

Workspace-scoped cutover gates via FeatureFlags. All flags default to
disabled. Enable per-workspace after verifying phase exit gates.

## Testing

Contract tests are frozen per ADR-001 Phase 0. Run with:

`ash
pytest tests/contract -p no:cacheprovider
`

## Backends

All adapters use an in-memory backend by default. SQLite and PostgreSQL
backends share the same trait contract and are configured per deployment.
