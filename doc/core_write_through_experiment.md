# Codex Core Write-Through Experiment

## Scope

`scripts/test-kogwistar-codex-core.ps1` runs a custom Codex binary built from
the upstream `ThreadManager` path. Unlike the external MCP experiment, this
binary passes Kogwistar implementations directly into Codex:

- `KogwistarThreadStore` for canonical thread and rollout persistence.
- `KogwistarAgentGraphStore` for spawn topology.
- `KogwistarAttachmentStore` for attachment persistence.

The stores share one Kogwistar `InMemoryStore`. This verifies real Codex core
write-through without modifying vendored Codex source. It does not yet verify a
durable backend or every `ThreadStore` operation.

## Verified Result

A real model turn returned `CORE-WIRED-OK`, followed by:

```json
{"type":"kogwistar.history","thread_id":"01a2770f-172a-70a1-8e00-c7b3721cdeba","items":17,"revision":"15"}
```

The initial failures were caused by the upstream sample's `ephemeral: true`
configuration, not by Kogwistar persistence. The custom binary uses
`ephemeral: false` and reads history before reporting completion.

## Run

```powershell
.\scripts\test-kogwistar-codex-core.ps1
```

Success prints `CORE_WRITE_THROUGH_PASS`. The runner copies Codex
configuration into a temporary home and preserves event logs on failure. Full
builds are milestone gates because `codex-core-api` has a large dependency
graph; ordinary adapter changes use focused tests instead.
