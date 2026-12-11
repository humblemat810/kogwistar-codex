\"\"\"Contract tests for KogwistarQueueStore.\"\"\"

from __future__ import annotations

import pytest

from kogwistar_codex.adapters.queue_store import KogwistarQueueStore


class TestQueueStore:
    def test_enqueue_update_delete_reorder(self):
        store = KogwistarQueueStore()
        q1 = store.enqueue(
            queue_scope="codex:pending-input:t1",
            item_id="item1",
            payload={"text": "first"},
        )
        assert q1.revision == 1

        q2 = store.enqueue(
            queue_scope="codex:pending-input:t1",
            item_id="item2",
            payload={"text": "second"},
        )
        assert q2.revision == 2

        page = store.dequeue_page(queue_scope="codex:pending-input:t1", limit=10)
        assert len(page) == 2

        # Update
        updated = store.update_item(
            queue_scope="codex:pending-input:t1",
            item_id="item1",
            payload={"text": "updated"},
            base_revision=q2.revision,
        )
        assert updated.payload["text"] == "updated"

        # Delete
        store.delete_item(
            queue_scope="codex:pending-input:t1",
            item_id="item2",
            base_revision=updated.revision,
        )
        page_after = store.dequeue_page(queue_scope="codex:pending-input:t1", limit=10)
        assert len(page_after) == 1

    def test_atomic_reorder_permutation(self):
        store = KogwistarQueueStore()
        store.enqueue(queue_scope="q1", item_id="a", payload={})
        store.enqueue(queue_scope="q1", item_id="b", payload={})
        store.enqueue(queue_scope="q1", item_id="c", payload={})
        rev = store.get_revision("q1")

        # Valid permutation
        store.reorder(queue_scope="q1", item_ids=["c", "a", "b"], base_revision=rev)
        page = store.dequeue_page(queue_scope="q1", limit=10)
        assert [p.item_id for p in page] == ["c", "a", "b"]

        # Invalid permutation (missing item)
        with pytest.raises(ValueError, match="permutation"):
            store.reorder(
                queue_scope="q1",
                item_ids=["c", "a"],
                base_revision=store.get_revision("q1"),
            )

    def test_revision_watch_changed_after(self):
        store = KogwistarQueueStore()
        rev1 = store.get_revision("q_watch")
        store.enqueue(queue_scope="q_watch", item_id="i1", payload={})
        rev2 = store.get_revision("q_watch")
        assert rev2 > rev1

        changed = store.changed_after(queue_scope="q_watch", after_revision=rev1)
        assert "q_watch" in changed

        # No change after current revision
        changed_none = store.changed_after(queue_scope="q_watch", after_revision=rev2)
        assert changed_none == []
