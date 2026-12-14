# Rust Migration Tracklist

## Frozen Test Batch

The current slice contains 10 integration tests. New tests require a
reproduced regression or an explicit contract change.

| Selector | Result |
|---|---|
| `tests/agent_graph_store_contract.rs::upsert_reparents_one_child_and_filters_status` | PASS |
| `tests/agent_graph_store_contract.rs::descendants_are_breadth_first_sorted_and_cycle_safe` | PASS |
| `tests/agent_graph_store_contract.rs::graph_records_are_workspace_isolated` | PASS |
| `tests/queue_store_contract.rs::queue_supports_mutation_pagination_reorder_and_revision_watch` | PASS |
| `tests/queue_store_contract.rs::queue_enforces_codex_capacity` | PASS |
| `tests/queue_store_contract.rs::cloned_stores_serialize_concurrent_enqueue` | PASS |
| `tests/queue_store_contract.rs::queues_are_workspace_isolated` | PASS |
| `tests/attachment_store_contract.rs::persistent_image_upload_resolves_metadata_and_bytes` | PASS |
| `tests/attachment_store_contract.rs::ephemeral_upload_stays_inline_and_missing_references_fail_closed` | PASS |
| `tests/attachment_store_contract.rs::tool_audio_preserves_declared_mime_type` | PASS |

Validation: `cargo test --all-targets` passed 10/10 on Linux with Rust
1.100.1. `cargo fmt --check` and `cargo clippy --all-targets -- -D warnings`
also passed. GitHub Actions run 49180546426 passed all three steps on
`ubuntu-latest`.

## Implementation Items

| ID | Item | State |
|---|---|---|
| RUST-01 | Import real Codex traits and pinned Kogwistar store dependencies | PASS |
| RUST-02 | Implement `AgentGraphStore` using canonical Kogwistar graph mutations | PASS: in-memory backend |
| RUST-03 | Implement pending-input `QueueStore`, including revision watch and atomic reorder | PASS: shared-clone operation lock only |
| RUST-04 | Implement persistent and ephemeral `AttachmentStore` behavior | PASS: in-memory backend |
| RUST-05 | Reproduce vendoring and run the frozen batch in GitHub Actions | PASS: run 49180546426 |
| RUST-06 | Implement `ThreadStore` against Codex's complete current trait | OPEN |
| RUST-07 | Replace `StateRuntime` state/recovery semantics with Kogwistar projections | OPEN |
| RUST-08 | Implement parser, memory, compaction, and governed-execution slices | OPEN |
| RUST-09 | Prove PostgreSQL atomicity, cross-process queue coordination, and distributed authority | OPEN |
| RUST-10 | Compile on Windows | BLOCKED: upstream Codex PTY defect, see `doc/upstream_codex_windows_build_issue.md` |

The frozen slice is 10/10 passing. No full ADR phase is marked complete, and
in-memory success is not evidence of distributed or PostgreSQL authority.
