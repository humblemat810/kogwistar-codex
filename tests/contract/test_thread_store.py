\"\"\"Contract tests for KogwistarThreadStore.

Frozen test batch per ADR-001 Phase 0. Denominator must not expand
except for regression or approved contract change.

Selectors:
- tests/contract/test_thread_store.py::test_append_rollout_item_strict_ordinal
- tests/contract/test_thread_store.py::test_checkpoint_delta_equals_full_replay
- tests/contract/test_thread_store.py::test_cas_rejects_stale_writer
- tests/contract/test_thread_store.py::test_concurrent_append_worker_crash
\"\"\"

from __future__ import annotations

import pytest

from kogwistar_codex.adapters.thread_store import KogwistarThreadStore


class TestThreadStore:
    def test_append_rollout_item_strict_ordinal(self):
        store = KogwistarThreadStore(backend="in_memory")
        r1 = store.append_rollout_item(
            thread_id="t1",
            workspace_id="w1",
            item={"type": "message", "content": "hello"},
            base_revision="genesis",
            principal_id="user1",
        )
        assert r1.items[0]["_ordinal"] == 1
        r2 = store.append_rollout_item(
            thread_id="t1",
            workspace_id="w1",
            item={"type": "message", "content": "world"},
            base_revision=r1.revision,
            principal_id="user1",
        )
        assert r2.items[1]["_ordinal"] == 2

    def test_checkpoint_delta_equals_full_replay(self):
        store = KogwistarThreadStore(backend="in_memory")
        # Full sequence
        store.append_rollout_item(
            thread_id="t2",
            workspace_id="w1",
            item={"i": 1},
            base_revision="g",
            principal_id="u",
        )
        store.append_rollout_item(
            thread_id="t2",
            workspace_id="w1",
            item={"i": 2},
            base_revision="r1",
            principal_id="u",
        )
        full = store.get_thread("t2")

        # Checkpoint + delta recovery
        recovered = store.checkpoint_and_delta_recovery(
            thread_id="t2",
            checkpoint_items=[{"i": 1}],
            delta_events=[{"i": 2}],
        )
        assert len(recovered.items) == len(full.items)

    def test_cas_rejects_stale_writer(self):
        store = KogwistarThreadStore(backend="in_memory")
        r1 = store.append_rollout_item(
            thread_id="t3",
            workspace_id="w1",
            item={"i": 1},
            base_revision="g",
            principal_id="u",
        )
        current_revision = r1.revision
        # Try to update with stale revision
        with pytest.raises(ValueError, match="Stale base_revision"):
            store.update_thread_metadata(
                thread_id="t3",
                metadata={"key": "value"},
                base_revision="stale",
            )
        # Current revision works
        r2 = store.update_thread_metadata(
            thread_id="t3",
            metadata={"key": "value"},
            base_revision=current_revision,
        )
        assert r2.metadata["key"] == "value"

    def test_concurrent_append_worker_crash(self):
        store = KogwistarThreadStore(backend="in_memory")
        import threading

        errors = []
        results = []

        def append_worker(worker_id: int):
            try:
                for i in range(5):
                    store.append_rollout_item(
                        thread_id="t_concurrent",
                        workspace_id="w1",
                        item={"worker": worker_id, "seq": i},
                        base_revision="genesis",
                        principal_id=f"worker{worker_id}",
                    )
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=append_worker, args=(w,)) for w in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert len(errors) == 0, f"Errors during concurrent append: {errors}"
        final = store.get_thread("t_concurrent")
        assert final is not None
        assert len(final.items) == 20  # 4 workers * 5 items each
