\"\"\"Contract tests for KogwistarCompactionAdapter.\"\"\"

from __future__ import annotations

import pytest

from kogwistar_codex.adapters.compaction import KogwistarCompactionAdapter


class TestCompactionAdapter:
    def test_compaction_node_preserves_metadata(self):
        store = KogwistarCompactionAdapter()
        node = store.create_compaction(
            thread_id="t1",
            cutoff_ordinal=10,
            history_version="v1",
            model_slug="codex-compact-v1",
            compaction_hash="abc123",
            source_event_range=(1, 10),
            token_accounting={"input_tokens": 1000, "summary_tokens": 250},
            summary_payload={"summary": "compacted conversation"},
        )
        assert node.thread_id == "t1"
        assert node.cutoff_ordinal == 10
        assert node.history_version == "v1"
        assert node.model_slug == "codex-compact-v1"
        assert node.compaction_hash == "abc123"
        assert node.source_event_range == (1, 10)

    def test_compaction_edges(self):
        store = KogwistarCompactionAdapter()
        node = store.create_compaction(
            thread_id="t2",
            cutoff_ordinal=5,
            history_version="v1",
            model_slug="m1",
            compaction_hash="hash",
            source_event_range=(1, 5),
            token_accounting={"input_tokens": 500, "summary_tokens": 125},
            derived_from_node_id="prev",
            resume_after_event_id="evt6",
            compacted_item_ids=["item1", "item2"],
        )
        edges = store.get_compaction_edges(node_id=node.node_id)
        assert "item1" in edges["compacts"]
        assert "item2" in edges["compacts"]
        assert edges["derived_from"] == ["prev"]
        assert edges["resume_after"] == ["evt6"]

    def test_resume_from_compaction_equals_baseline(self):
        store = KogwistarCompactionAdapter()
        node = store.create_compaction(
            thread_id="t3",
            cutoff_ordinal=3,
            history_version="v1",
            model_slug="m1",
            compaction_hash="hash",
            source_event_range=(1, 3),
            token_accounting={"input_tokens": 300, "summary_tokens": 75},
            resume_after_event_id="evt4",
        )
        resumed = store.resume_from_compaction(
            compaction_node_id=node.node_id,
            later_events=[{"event_id": "evt4", "data": "resumed event"}],
        )
        assert resumed["cutoff_ordinal"] == 3
        assert len(resumed["resumed_events"]) == 1

    def test_rebuild_from_canonical_events(self):
        store = KogwistarCompactionAdapter()
        events = [
            {"event_id": f"evt{i}", "payload": {"data": f"event {i}"}}
            for i in range(1, 6)
        ]
        node = store.rebuild_from_canonical_events(
            thread_id="t4",
            events=events,
            cutoff_ordinal=3,
        )
        assert node.cutoff_ordinal == 3
        assert node.compaction_hash is not None
        assert node.resume_after_event_id == "evt4"
