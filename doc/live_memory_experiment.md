# Live Codex Memory Experiment

## Scope

`scripts/test-live-codex-memory.ps1` verifies a real Codex CLI call through the
`search_codex_history` MCP tool. It seeds a Kogwistar thread with a unique fact,
indexes the canonical rollout item, and requires Codex to return the fact and
its evidence node. It does not yet prove that new Codex sessions write through
`KogwistarThreadStore`; that write-through path remains `CODEX-11`.

The runner copies Codex configuration into an isolated temporary `CODEX_HOME`
and uses `--ephemeral`. Unrelated MCP servers are removed only from that copy.
It uses `--approve-for-me` because the default `never` policy blocks MCP tool
execution, and `-m nim-glm` to match the verified model path. It never modifies
the normal Codex configuration or persists the experiment session. The MCP
server builds under WSL to avoid the documented upstream Windows PTY build
failure.

## Run

```powershell
.\scripts\test-live-codex-memory.ps1
```

The default uses deterministic lexical vectors so the tool path can run without
a separate embedding service. For actual provider-backed semantic embeddings,
set these before running:

- `KOGWISTAR_CODEX_EMBEDDING_BASE_URL`: OpenAI-compatible base URL ending in
  `/v1`.
- `KOGWISTAR_CODEX_EMBEDDING_API_KEY`: provider credential, kept out of logs.
- `KOGWISTAR_CODEX_EMBEDDING_MODEL`: embedding model accepted by that provider.

Success prints `LIVE_MEMORY_PASS`. Any missing tool call, token, or canonical
evidence node fails the experiment and preserves the isolated JSONL event log.

## Verified Result

The isolated real Codex CLI run completed with `nim-glm` and printed
`LIVE_MEMORY_PASS`. Codex invoked `search_codex_history`, returned
`KX-417-OMEGA`, and cited
`codex.thread_item:00000000-0000-0000-0000-0000000000c8:00000000000000000001`.
The result included `codex.thread.parent` and `codex.thread.forked_from` edges.

This verifies live model-to-MCP-to-Kogwistar retrieval with deterministic
lexical vectors. It does not yet verify provider-backed semantic embeddings,
LLM-Wiki memory integration, or write-through of new Codex sessions.
