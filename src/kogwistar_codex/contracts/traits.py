\"\"\"Codex-facing trait contracts for Kogwistar-backed adapters.

Phase 0: Contract Freeze. These traits define the observable behavior that
every Kogwistar-backed adapter must implement. Frozen test selectors are
defined per trait and must not expand after implementation begins except
for a reproduced regression or an approved contract change.

See ADR-001 sections:
- Canonical Event Model
- State Recovery
- Queue Separation / Pending Input Queue Contract
- Agent Topology
- Attachment Store
- Parser Integration
- Memory and Compaction
- Distributed Execution
\"\"\"

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable
import uuid


@dataclass(frozen=True)
class ThreadRecord:
    \"\"\"A thread record in canonical thread history.\"\"\"

    thread_id: str
    workspace_id: str
    items: list[dict[str, Any]]
    metadata: dict[str, Any]
    revision: str
    created_at: str
    updated_at: str


@dataclass(frozen=True)
class QueueItem:
    \"\"\"A pending-input queue item.\"\"\"

    item_id: str
    payload: dict[str, Any]
    revision: int
    created_at: str
    updated_at: str


@dataclass(frozen=True)
class GraphNode:
    \"\"\"A graph node in the Kogwistar-backed topology.\"\"\"

    node_id: str
    kind: str
    workspace_id: str
    properties: dict[str, Any]
    revision: str


@dataclass(frozen=True)
class GraphEdge:
    \"\"\"A graph edge in the Kogwistar-backed topology.\"\"\"

    edge_id: str
    source_node_id: str
    target_node_id: str
    kind: str
    properties: dict[str, Any]
    revision: str


@runtime_checkable
class ThreadStoreTrait(Protocol):
    \"\"\"Codex ThreadStore trait backed by Kogwistar canonical events.

    Observable contract:
    - append_rollout_item: immutable append, strict per-thread ordinal
    - get_thread: read thread history and metadata
    - update_thread_metadata: revision-gated metadata update
    - search_threads: workspace-scoped thread search
    - resume/fork/revert/archive: state recovery operations
    - checkpoint_and_delta_recovery: checkpoint + delta == full replay
    \"\"\"

    def append_rollout_item(
        self,
        *,
        thread_id: str,
        workspace_id: str,
        item: dict[str, Any],
        base_revision: str,
        principal_id: str,
        idempotency_key: str | None = None,
    ) -> ThreadRecord: ...

    def get_thread(self, thread_id: str) -> ThreadRecord | None: ...

    def update_thread_metadata(
        self,
        *,
        thread_id: str,
        metadata: dict[str, Any],
        base_revision: str,
    ) -> ThreadRecord: ...

    def search_threads(
        self,
        *,
        workspace_id: str,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ThreadRecord]: ...

    def resume_thread(
        self,
        *,
        thread_id: str,
        to_revision: str | None = None,
    ) -> ThreadRecord: ...

    def fork_thread(
        self,
        *,
        source_thread_id: str,
        new_thread_id: str,
        base_revision: str,
    ) -> ThreadRecord: ...

    def revert_thread(
        self,
        *,
        thread_id: str,
        to_revision: str,
        principal_id: str,
    ) -> ThreadRecord: ...

    def archive_thread(
        self,
        *,
        thread_id: str,
        principal_id: str,
    ) -> None: ...


@runtime_checkable
class AgentGraphStoreTrait(Protocol):
    \"\"\"Codex AgentGraphStore trait backed by Kogwistar graph.

    Required node kinds per ADR-001:
    codex.thread, codex.agent, codex.turn, codex.item,
    codex.tool_call, codex.attachment, codex.compaction,
    codex.memory, codex.document, codex.source_span

    Required edge kinds:
    spawned, contains, precedes, produced, calls, attaches_to,
    derived_from, supports, supersedes, compacts, resume_after

    Compatibility:
    - A child has at most one persisted parent.
    - Upsert replaces the directional parent/child edge.
    \"\"\"

    def upsert_node(
        self,
        *,
        node_id: str,
        kind: str,
        workspace_id: str,
        properties: dict[str, Any],
    ) -> GraphNode: ...

    def upsert_edge(
        self,
        *,
        edge_id: str,
        source_node_id: str,
        target_node_id: str,
        kind: str,
        properties: dict[str, Any],
    ) -> GraphEdge: ...

    def get_node(self, node_id: str) -> GraphNode | None: ...

    def get_edge(self, edge_id: str) -> GraphEdge | None: ...

    def get_children(self, parent_node_id: str) -> list[GraphNode]: ...

    def get_parent(self, child_node_id: str) -> GraphNode | None: ...

    def get_edges(
        self,
        *,
        source_node_id: str | None = None,
        target_node_id: str | None = None,
        kind: str | None = None,
    ) -> list[GraphEdge]: ...

    def set_parent(
        self,
        *,
        child_node_id: str,
        parent_node_id: str,
        edge_kind: str = \"spawned\",
    ) -> GraphEdge: ...


@runtime_checkable
class QueueStoreTrait(Protocol):
    \"\"\"Codex QueueStore trait for editable pending-input queues.

    Distinct logical queue scopes per ADR-001:
    - codex:pending-input:<thread_id>
    - agent-event-controls:run:<run_id>
    - codex:memory-extract:<workspace_id>
    - codex:memory-consolidate:<workspace_id>
    - codex:projection:<namespace>

    Observable contract:
    - Stable revision that changes on mutation
    - Changed thread IDs and revisions after a supplied revision
    - Enqueue with item ID and payload
    - Ordered page reads
    - Update and delete by item ID
    - Atomic reorder (supplied IDs exactly one permutation of current queue)
    - Durable acknowledgement when submission enters canonical history
    \"\"\"

    def enqueue(
        self,
        *,
        queue_scope: str,
        item_id: str,
        payload: dict[str, Any],
    ) -> QueueItem: ...

    def dequeue_page(
        self,
        *,
        queue_scope: str,
        limit: int = 50,
        offset: int = 0,
    ) -> list[QueueItem]: ...

    def update_item(
        self,
        *,
        queue_scope: str,
        item_id: str,
        payload: dict[str, Any],
        base_revision: int,
    ) -> QueueItem: ...

    def delete_item(
        self,
        *,
        queue_scope: str,
        item_id: str,
        base_revision: int,
    ) -> None: ...

    def reorder(
        self,
        *,
        queue_scope: str,
        item_ids: list[str],
        base_revision: int,
    ) -> None: ...

    def get_revision(self, queue_scope: str) -> int: ...

    def changed_after(
        self,
        *,
        queue_scope: str,
        after_revision: int,
    ) -> list[str]: ...

    def acknowledge(
        self,
        *,
        queue_scope: str,
        item_id: str,
        canonical_event_id: str,
    ) -> None: ...


@runtime_checkable
class StateRuntimeTrait(Protocol):
    \"\"\"Codex StateRuntime trait backed by checkpointed projections.

    State recovery uses checkpoint + subsequent deltas:
    checkpoint or compaction snapshot + subsequent canonical events
    / state updates = recovered state.

    The adapter must add:
    - codex.thread.v1 projection schema
    - codex.state.v1 projection schema
    - Snapshot schema migration rules
    - Rebuild-from-event behavior when projection schema is incompatible
    - Projection conflict error preventing older writer from publishing
    \"\"\"

    def checkpoint_projection(
        self,
        *,
        namespace: str,
        key: str,
        state: dict[str, Any],
        base_revision: str,
    ) -> str: ...

    def restore_projection(
        self,
        *,
        namespace: str,
        key: str,
    ) -> tuple[dict[str, Any], str] | None: ...

    def apply_state_delta(
        self,
        *,
        namespace: str,
        key: str,
        delta: dict[str, Any],
        base_revision: str,
    ) -> str: ...

    def rebuild_from_events(
        self,
        *,
        namespace: str,
        key: str,
        events: list[dict[str, Any]],
    ) -> dict[str, Any]: ...

    def publish_snapshot(
        self,
        *,
        namespace: str,
        key: str,
        snapshot: dict[str, Any],
        expected_revision: str,
    ) -> str: ...


@dataclass(frozen=True)
class ContractTestSelector:
    \"\"\"A frozen contract test selector with backend and expected result.\"\"\"

    trait: str
    test_name: str
    selector: str
    backends: list[str]
    expected: str  # "PASS" | "SKIP" | "FAIL"


# Phase 0 frozen contract test selectors.
# Denominators must not expand except for regression or approved contract change.
CONTRACT_TEST_SELECTORS: list[ContractTestSelector] = [
    # ThreadStore trait
    ContractTestSelector(
        trait=\"ThreadStore\",
        test_name=\"test_append_rollout_item_strict_ordinal\",
        selector=\"tests/contract/test_thread_store.py::test_append_rollout_item_strict_ordinal\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"ThreadStore\",
        test_name=\"test_checkpoint_delta_equals_full_replay\",
        selector=\"tests/contract/test_thread_store.py::test_checkpoint_delta_equals_full_replay\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"ThreadStore\",
        test_name=\"test_cas_rejects_stale_writer\",
        selector=\"tests/contract/test_thread_store.py::test_cas_rejects_stale_writer\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"ThreadStore\",
        test_name=\"test_concurrent_append_worker_crash\",
        selector=\"tests/contract/test_thread_store.py::test_concurrent_append_worker_crash\",
        backends=[\"postgres\"],
        expected=\"PASS\",
    ),
    # AgentGraphStore trait
    ContractTestSelector(
        trait=\"AgentGraphStore\",
        test_name=\"test_child_at_most_one_parent\",
        selector=\"tests/contract/test_agent_graph_store.py::test_child_at_most_one_parent\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"AgentGraphStore\",
        test_name=\"test_upsert_replaces_parent_child_edge\",
        selector=\"tests/contract/test_agent_graph_store.py::test_upsert_replaces_parent_child_edge\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"AgentGraphStore\",
        test_name=\"test_edge_to_edge_endpoints\",
        selector=\"tests/contract/test_agent_graph_store.py::test_edge_to_edge_endpoints\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    # QueueStore trait
    ContractTestSelector(
        trait=\"QueueStore\",
        test_name=\"test_enqueue_update_delete_reorder\",
        selector=\"tests/contract/test_queue_store.py::test_enqueue_update_delete_reorder\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"QueueStore\",
        test_name=\"test_atomic_reorder_permutation\",
        selector=\"tests/contract/test_queue_store.py::test_atomic_reorder_permutation\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"QueueStore\",
        test_name=\"test_revision_watch_changed_after\",
        selector=\"tests/contract/test_queue_store.py::test_revision_watch_changed_after\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    # StateRuntime trait
    ContractTestSelector(
        trait=\"StateRuntime\",
        test_name=\"test_checkpoint_restore\",
        selector=\"tests/contract/test_state_runtime.py::test_checkpoint_restore\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"StateRuntime\",
        test_name=\"test_apply_state_delta\",
        selector=\"tests/contract/test_state_runtime.py::test_apply_state_delta\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"StateRuntime\",
        test_name=\"test_publish_snapshot_cas_rejects_stale\",
        selector=\"tests/contract/test_state_runtime.py::test_publish_snapshot_cas_rejects_stale\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    # AttachmentStore trait
    ContractTestSelector(
        trait=\"AttachmentStore\",
        test_name=\"test_upload_returns_stable_reference\",
        selector=\"tests/contract/test_attachment_store.py::test_upload_returns_stable_reference\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"AttachmentStore\",
        test_name=\"test_resolve_honors_ttl\",
        selector=\"tests/contract/test_attachment_store.py::test_resolve_honors_ttl\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"AttachmentStore\",
        test_name=\"test_backend_failure_retains_reference\",
        selector=\"tests/contract/test_attachment_store.py::test_backend_failure_retains_reference\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    # Memory trait
    ContractTestSelector(
        trait=\"Memory\",
        test_name=\"test_extraction_bounded_leased_retried\",
        selector=\"tests/contract/test_memory.py::test_extraction_bounded_leased_retried\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"Memory\",
        test_name=\"test_consolidation_singleton_fenced\",
        selector=\"tests/contract/test_memory.py::test_consolidation_singleton_fenced\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"Memory\",
        test_name=\"test_recall_respects_acl_and_limits\",
        selector=\"tests/contract/test_memory.py::test_recall_respects_acl_and_limits\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    # Compaction trait
    ContractTestSelector(
        trait=\"Compaction\",
        test_name=\"test_compaction_node_preserves_metadata\",
        selector=\"tests/contract/test_compaction.py::test_compaction_node_preserves_metadata\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
    ContractTestSelector(
        trait=\"Compaction\",
        test_name=\"test_resume_from_compaction_equals_baseline\",
        selector=\"tests/contract/test_compaction.py::test_resume_from_compaction_equals_baseline\",
        backends=[\"in_memory\", \"sqlite\", \"postgres\"],
        expected=\"PASS\",
    ),
]

SCHEMA_VERSION = 1
\"\"\"
Schema version for the canonical event model and projection contracts.
Bumped when the event schema or projection contract changes in a breaking way.
\"\"\"

DEFAULT_IDEMPOTENCY_KEY = str(uuid.uuid4())
