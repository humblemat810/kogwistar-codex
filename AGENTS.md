# Agent Notes

## Repository Scope

This repository has one task: integrate the Kogwistar stack into OpenAI Codex
so Kogwistar-backed implementations replace Codex-owned core substrate behind
Codex-compatible contracts.

This repository owns:

- Codex-facing Rust adapters and compatibility tests.
- Selection and wiring of Kogwistar implementations into a self-compiled Codex.
- Codex-side feature flags, backend configuration, and cutover rollback.
- End-to-end verification from Codex entry points through Kogwistar storage,
  memory, parsing, and governance integrations.
- Integration ADRs and the Codex replacement tracklist.

Kogwistar Core, Kogwistar Agent, Kogwistar Agent Suite, kg-doc-parser, and
Kogwistar LLM-Wiki are external dependency projects. Their own Rust ports,
parity audits, implementation checklists, and product semantics belong in
their respective repositories, not here.

Do not modify vendored or external dependency checkouts from this repository.
Record upstream defects with a precise reproduction so the owning project can
fix them. Codex protocol, UI, model, approval, and sandbox behavior also remain
upstream concerns unless an integration change is required.

## Tracking

Use `doc/codex_replacement_tracklist.md` for integration work only. Do not add
Kogwistar Core or LLM-Wiki migration items here. Completion means a working
Codex integration path with matching tests, not merely an adapter that
compiles or passes an isolated in-memory test.

Keep the frozen test selectors and backend evidence with each completed slice.
Distinguish in-memory, PostgreSQL, cross-process, and full Codex end-to-end
evidence. Never mark the full replacement complete from an adapter-only slice.

## Validation And Source Management

Prefer focused unit and contract tests during implementation. Do not pay the
full `codex-core-api` build cost for every adapter edit. Run targeted test
targets first, then `cargo test --all-targets` and
`cargo clippy --all-targets -- -D warnings` at a meaningful slice boundary.
Reserve full Codex binary builds for integration milestones and treat them as
pull-request-style verification gates after a batch of useful commits, not as
the default inner-loop check. Always run `cargo fmt --check` before committing.

Keep Codex and Kogwistar dependency revisions pinned. On every push, inspect
GitHub Actions and address failures rather than pushing and forgetting.
