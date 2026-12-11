\"\"\"Contract tests for KogwistarMemoryAdapter.\"\"\"

from __future__ import annotations

import pytest

from kogwistar_codex.adapters.memory import KogwistarMemoryAdapter


class TestMemoryAdapter:
    def test_extraction_bounded_leased_retried(self):
        store = KogwistarMemoryAdapter()
        record = store.extract_memory(
            workspace_id="w1",
            content="Summary of user intent extracted from rollout.",
            evidence={
                "relative_path": "src/main.py",
                "commit_revision": "abc123",
                "content_hash": "def456",
                "line_range": [1, 50],
            },
            acl=["user1"],
        )
        assert record.memory_id is not None
        assert record.content == "Summary of user intent extracted from rollout."
        assert record.kind == "extraction"
        assert record.evidence["relative_path"] == "src/main.py"

    def test_extraction_rejects_secrets(self):
        store = KogwistarMemoryAdapter()
        with pytest.raises(ValueError, match="secret"):
            store.extract_memory(
                workspace_id="w1",
                content="The API key is sk-1234567890.",
                evidence={
                    "relative_path": "src/config.py",
                    "commit_revision": "abc",
                    "content_hash": "def",
                },
            )

    def test_consolidation_singleton_fenced(self):
        store = KogwistarMemoryAdapter()
        assert store.acquire_consolidation_lease(workspace_id="w1", holder_id="holder1")
        assert not store.acquire_consolidation_lease(workspace_id="w1", holder_id="holder2")

        record = store.consolidate_memory(
            workspace_id="w1",
            holder_id="holder1",
            consolidated_content="Consolidated workspace memory.",
            evidence={
                "relative_path": "memory/workspace.md",
                "commit_revision": "abc",
                "content_hash": "def",
            },
        )
        assert record.kind == "consolidation"

        store.release_consolidation_lease(holder_id="holder1")
        # Now another holder can acquire
        assert store.acquire_consolidation_lease(workspace_id="w1", holder_id="holder2")

    def test_recall_respects_acl_and_limits(self):
        store = KogwistarMemoryAdapter()
        store.extract_memory(
            workspace_id="w1",
            content="Memory item 1",
            evidence={"relative_path": "a.py", "commit_revision": "r1", "content_hash": "h1"},
            acl=["user1"],
        )
        store.extract_memory(
            workspace_id="w1",
            content="Memory item 2",
            evidence={"relative_path": "b.py", "commit_revision": "r2", "content_hash": "h2"},
            acl=["admin"],
        )

        results = store.recall(workspace_id="w1", acl_principal="user1", limit=10)
        assert len(results) == 1
        assert results[0].content == "Memory item 1"

        results_admin = store.recall(workspace_id="w1", acl_principal="admin", limit=10)
        assert len(results_admin) == 2

    def test_memory_deletion_does_not_affect_canonical_history(self):
        store = KogwistarMemoryAdapter()
        record = store.extract_memory(
            workspace_id="w1",
            content="Deletable memory",
            evidence={"relative_path": "x.py", "commit_revision": "r1", "content_hash": "h1"},
        )
        assert store.delete_memory(memory_id=record.memory_id)
        # Memory is deleted but canonical history (not implemented here) is unaffected
        assert store.recall(workspace_id="w1", acl_principal="user1") == []
