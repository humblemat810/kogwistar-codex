\"\"\"Contract tests for KogwistarAgentGraphStore.\"\"\"

from __future__ import annotations

import pytest

from kogwistar_codex.adapters.agent_graph_store import KogwistarAgentGraphStore


class TestAgentGraphStore:
    def test_child_at_most_one_parent(self):
        store = KogwistarAgentGraphStore()
        store.upsert_node(node_id="p1", kind="codex.agent", workspace_id="w1", properties={})
        store.upsert_node(node_id="c1", kind="codex.agent", workspace_id="w1", properties={})

        store.set_parent(child_node_id="c1", parent_node_id="p1")
        parent = store.get_parent(child_node_id="c1")
        assert parent is not None
        assert parent.node_id == "p1"

        # Second parent should replace
        store.upsert_node(node_id="p2", kind="codex.agent", workspace_id="w1", properties={})
        store.set_parent(child_node_id="c1", parent_node_id="p2")
        parent2 = store.get_parent(child_node_id="c1")
        assert parent2 is not None
        assert parent2.node_id == "p2"

    def test_upsert_replaces_parent_child_edge(self):
        store = KogwistarAgentGraphStore()
        store.upsert_node(node_id="p", kind="codex.agent", workspace_id="w1", properties={})
        store.upsert_node(node_id="c", kind="codex.agent", workspace_id="w1", properties={})

        edge1 = store.set_parent(child_node_id="c", parent_node_id="p")
        edges = store.get_edges(source_node_id="p", kind="spawned")
        assert len(edges) == 1

        # Upsert same edge replaces it
        edge2 = store.upsert_edge(
            edge_id=edge1.edge_id,
            source_node_id="p",
            target_node_id="c",
            kind="spawned",
            properties={"updated": True},
        )
        assert edge2.revision != edge1.revision
        edges2 = store.get_edges(source_node_id="p", kind="spawned")
        assert len(edges2) == 1

    def test_edge_to_edge_endpoints(self):
        store = KogwistarAgentGraphStore()
        store.upsert_node(node_id="n1", kind="codex.thread", workspace_id="w1", properties={})
        store.upsert_node(node_id="n2", kind="codex.turn", workspace_id="w1", properties={})
        store.upsert_node(node_id="n3", kind="codex.item", workspace_id="w1", properties={})

        # Edge-to-edge: n1 -> n2, n2 -> n3
        e1 = store.upsert_edge(
            edge_id="e1",
            source_node_id="n1",
            target_node_id="n2",
            kind="contains",
            properties={},
        )
        e2 = store.upsert_edge(
            edge_id="e2",
            source_node_id="n2",
            target_node_id="n3",
            kind="contains",
            properties={},
        )

        # Both edges exist independently (edge-to-edge, not flattened)
        edges_from_n2 = store.get_edges(source_node_id="n2")
        assert len(edges_from_n2) == 1
        assert edges_from_n2[0].target_node_id == "n3"
