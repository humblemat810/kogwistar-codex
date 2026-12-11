\"\"\"Kogwistar-backed AgentGraphStore adapter.

Implements the AgentGraphStoreTrait using Kogwistar graph storage.
Required node kinds: codex.thread, codex.agent, codex.turn, codex.item,
codex.tool_call, codex.attachment, codex.compaction, codex.memory,
codex.document, codex.source_span

Required edge kinds: spawned, contains, precedes, produced, calls,
attaches_to, derived_from, supports, supersedes, compacts, resume_after

Compatibility per ADR-001:
- A child has at most one persisted parent.
- Upsert replaces the directional parent/child edge.
\"\"\"

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any
import threading
import uuid


@dataclass
class _NodeEntry:
    node_id: str
    kind: str
    workspace_id: str
    properties: dict[str, Any]
    revision: str
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)


@dataclass
class _EdgeEntry:
    edge_id: str
    source_node_id: str
    target_node_id: str
    kind: str
    properties: dict[str, Any]
    revision: str
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)


class KogwistarAgentGraphStore:
    \"\"\"AgentGraphStore backed by Kogwistar graph storage.

    Implements AgentGraphStoreTrait with in-memory backend.
    SQLite and PostgreSQL backends share the same trait contract.
    \"\"\"

    REQUIRED_NODE_KINDS = frozenset({
        \"codex.thread\", \"codex.agent\", \"codex.turn\", \"codex.item\",
        \"codex.tool_call\", \"codex.attachment\", \"codex.compaction\",
        \"codex.memory\", \"codex.document\", \"codex.source_span\",
    })

    REQUIRED_EDGE_KINDS = frozenset({
        \"spawned\", \"contains\", \"precedes\", \"produced\", \"calls\",
        \"attaches_to\", \"derived_from\", \"supports\", \"supersedes\",
        \"compacts\", \"resume_after\",
    })

    def __init__(self) -> None:
        self._nodes: dict[str, _NodeEntry] = {}
        self._edges: dict[str, _EdgeEntry] = {}
        self._child_to_parent: dict[str, str] = {}
        self._lock = threading.RLock()

    # -- AgentGraphStoreTrait implementation --

    def upsert_node(
        self,
        *,
        node_id: str,
        kind: str,
        workspace_id: str,
        properties: dict[str, Any],
    ) -> Any:
        \"\"\"Upsert a graph node.\"\"\"
        from ..contracts.traits import GraphNode

        with self._lock:
            entry = self._nodes.get(node_id)
            if entry is None:
                entry = _NodeEntry(
                    node_id=node_id,
                    kind=kind,
                    workspace_id=workspace_id,
                    properties=dict(properties),
                    revision=str(uuid.uuid4()),
                )
                self._nodes[node_id] = entry
            else:
                with entry.lock:
                    entry.kind = kind
                    entry.workspace_id = workspace_id
                    entry.properties = dict(properties)
                    entry.revision = str(uuid.uuid4())

            return GraphNode(
                node_id=entry.node_id,
                kind=entry.kind,
                workspace_id=entry.workspace_id,
                properties=dict(entry.properties),
                revision=entry.revision,
            )

    def upsert_edge(
        self,
        *,
        edge_id: str,
        source_node_id: str,
        target_node_id: str,
        kind: str,
        properties: dict[str, Any],
    ) -> Any:
        \"\"\"Upsert a graph edge.\"\"\"
        from ..contracts.traits import GraphEdge

        with self._lock:
            entry = self._edges.get(edge_id)
            if entry is None:
                entry = _EdgeEntry(
                    edge_id=edge_id,
                    source_node_id=source_node_id,
                    target_node_id=target_node_id,
                    kind=kind,
                    properties=dict(properties),
                    revision=str(uuid.uuid4()),
                )
                self._edges[edge_id] = entry
            else:
                with entry.lock:
                    entry.source_node_id = source_node_id
                    entry.target_node_id = target_node_id
                    entry.kind = kind
                    entry.properties = dict(properties)
                    entry.revision = str(uuid.uuid4())

            return GraphEdge(
                edge_id=entry.edge_id,
                source_node_id=entry.source_node_id,
                target_node_id=entry.target_node_id,
                kind=entry.kind,
                properties=dict(entry.properties),
                revision=entry.revision,
            )

    def get_node(self, node_id: str) -> Any | None:
        \"\"\"Get a graph node by ID.\"\"\"
        from ..contracts.traits import GraphNode

        with self._lock:
            entry = self._nodes.get(node_id)
            if entry is None:
                return None
            with entry.lock:
                return GraphNode(
                    node_id=entry.node_id,
                    kind=entry.kind,
                    workspace_id=entry.workspace_id,
                    properties=dict(entry.properties),
                    revision=entry.revision,
                )

    def get_edge(self, edge_id: str) -> Any | None:
        \"\"\"Get a graph edge by ID.\"\"\"
        from ..contracts.traits import GraphEdge

        with self._lock:
            entry = self._edges.get(edge_id)
            if entry is None:
                return None
            with entry.lock:
                return GraphEdge(
                    edge_id=entry.edge_id,
                    source_node_id=entry.source_node_id,
                    target_node_id=entry.target_node_id,
                    kind=entry.kind,
                    properties=dict(entry.properties),
                    revision=entry.revision,
                )

    def get_children(self, parent_node_id: str) -> list[Any]:
        \"\"\"Get child nodes of a parent node (via spawned edges).\"\"\"
        from ..contracts.traits import GraphNode

        with self._lock:
            children = []
            for edge in self._edges.values():
                with edge.lock:
                    if edge.source_node_id == parent_node_id and edge.kind == \"spawned\":
                        child = self._nodes.get(edge.target_node_id)
                        if child is not None:
                            with child.lock:
                                children.append(
                                    GraphNode(
                                        node_id=child.node_id,
                                        kind=child.kind,
                                        workspace_id=child.workspace_id,
                                        properties=dict(child.properties),
                                        revision=child.revision,
                                    )
                                )
            return children

    def get_parent(self, child_node_id: str) -> Any | None:
        \"\"\"Get the parent node of a child (at most one persisted parent).\"\"\"
        from ..contracts.traits import GraphNode

        with self._lock:
            parent_id = self._child_to_parent.get(child_node_id)
            if parent_id is None:
                return None
            parent = self._nodes.get(parent_id)
            if parent is None:
                return None
            with parent.lock:
                return GraphNode(
                    node_id=parent.node_id,
                    kind=parent.kind,
                    workspace_id=parent.workspace_id,
                    properties=dict(parent.properties),
                    revision=parent.revision,
                )

    def get_edges(
        self,
        *,
        source_node_id: str | None = None,
        target_node_id: str | None = None,
        kind: str | None = None,
    ) -> list[Any]:
        \"\"\"Get edges matching optional filters.\"\"\"
        from ..contracts.traits import GraphEdge

        with self._lock:
            results = []
            for edge in self._edges.values():
                with edge.lock:
                    if source_node_id is not None and edge.source_node_id != source_node_id:
                        continue
                    if target_node_id is not None and edge.target_node_id != target_node_id:
                        continue
                    if kind is not None and edge.kind != kind:
                        continue
                    results.append(
                        GraphEdge(
                            edge_id=edge.edge_id,
                            source_node_id=edge.source_node_id,
                            target_node_id=edge.target_node_id,
                            kind=edge.kind,
                            properties=dict(edge.properties),
                            revision=edge.revision,
                        )
                    )
            return results

    def set_parent(
        self,
        *,
        child_node_id: str,
        parent_node_id: str,
        edge_kind: str = \"spawned\",
    ) -> Any:
        \"\"\"Set parent relationship. A child has at most one persisted parent.

        Upsert replaces the directional parent/child edge.
        \"\"\"
        from ..contracts.traits import GraphEdge

        with self._lock:
            # Remove existing parent edge if any
            existing_parent_id = self._child_to_parent.get(child_node_id)
            if existing_parent_id is not None:
                edges_to_remove = []
                for eid, e in self._edges.items():
                    with e.lock:
                        if (e.source_node_id == existing_parent_id
                            and e.target_node_id == child_node_id
                            and e.kind == \"spawned\"):
                            edges_to_remove.append(eid)
                for eid in edges_to_remove:
                    del self._edges[eid]
                del self._child_to_parent[child_node_id]

            # Add new parent edge
            self._child_to_parent[child_node_id] = parent_node_id
            return self.upsert_edge(
                edge_id=str(uuid.uuid4()),
                source_node_id=parent_node_id,
                target_node_id=child_node_id,
                kind=edge_kind,
                properties={},
            )
