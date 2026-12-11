\"\"\"Kogwistar-backed QueueStore adapter.

Implements the QueueStoreTrait for editable pending-input queues.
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

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any
import threading
import uuid


@dataclass
class _QueueEntry:
    queue_scope: str
    items: list[dict[str, Any]]
    revision: int
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)


class KogwistarQueueStore:
    \"\"\"QueueStore backed by Kogwistar named queue storage.

    Implements QueueStoreTrait with in-memory backend.
    SQLite and PostgreSQL backends share the same trait contract.
    \"\"\"

    def __init__(self) -> None:
        self._queues: dict[str, _QueueEntry] = {}
        self._lock = threading.RLock()
        self._acknowledgements: dict[str, str] = {}  # item_id -> canonical_event_id

    def _queue_key(self, queue_scope: str) -> str:
        return queue_scope

    def _ensure_queue(self, queue_scope: str) -> _QueueEntry:
        entry = self._queues.get(queue_scope)
        if entry is None:
            entry = _QueueEntry(
                queue_scope=queue_scope,
                items=[],
                revision=0,
            )
            self._queues[queue_scope] = entry
        return entry

    # -- QueueStoreTrait implementation --

    def enqueue(
        self,
        *,
        queue_scope: str,
        item_id: str,
        payload: dict[str, Any],
    ) -> Any:
        \"\"\"Enqueue an item with item ID and payload.\"\"\"
        from ..contracts.traits import QueueItem

        with self._lock:
            entry = self._ensure_queue(queue_scope)
            with entry.lock:
                # Check for duplicate item_id
                for existing in entry.items:
                    if existing.get(\"item_id\") == item_id:
                        raise ValueError(
                            f\"Duplicate item_id {item_id} in queue {queue_scope}\"
                        )

                entry.revision += 1
                item = {
                    \"item_id\": item_id,
                    \"payload\": dict(payload),
                    \"revision\": entry.revision,
                    \"created_at\": __import__(\"datetime\").datetime.now(
                        __import__(\"datetime\").timezone.utc
                    ).isoformat(),
                    \"updated_at\": __import__(\"datetime\").datetime.now(
                        __import__(\"datetime\").timezone.utc
                    ).isoformat(),
                }
                entry.items.append(item)
                return QueueItem(
                    item_id=item_id,
                    payload=dict(payload),
                    revision=entry.revision,
                    created_at=item[\"created_at\"],
                    updated_at=item[\"updated_at\"],
                )

    def dequeue_page(
        self,
        *,
        queue_scope: str,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Any]:
        \"\"\"Ordered page reads.\"\"\"
        from ..contracts.traits import QueueItem

        with self._lock:
            entry = self._queues.get(queue_scope)
            if entry is None:
                return []
            with entry.lock:
                page = entry.items[offset : offset + limit]
                return [
                    QueueItem(
                        item_id=item[\"item_id\"],
                        payload=dict(item[\"payload\"]),
                        revision=item[\"revision\"],
                        created_at=item[\"created_at\"],
                        updated_at=item[\"updated_at\"],
                    )
                    for item in page
                ]

    def update_item(
        self,
        *,
        queue_scope: str,
        item_id: str,
        payload: dict[str, Any],
        base_revision: int,
    ) -> Any:
        \"\"\"Update an item by item ID with revision gating.\"\"\"
        from ..contracts.traits import QueueItem

        with self._lock:
            entry = self._queues.get(queue_scope)
            if entry is None:
                raise ValueError(f\"Queue {queue_scope} not found\")
            with entry.lock:
                if entry.revision != base_revision:
                    raise ValueError(
                        f\"Stale revision {base_revision}, current {entry.revision}\"
                    )
                for item in entry.items:
                    if item.get(\"item_id\") == item_id:
                        item[\"payload\"] = dict(payload)
                        entry.revision += 1
                        item[\"revision\"] = entry.revision
                        item[\"updated_at\"] = __import__(\"datetime\").datetime.now(
                            __import__(\"datetime\").timezone.utc
                        ).isoformat()
                        return QueueItem(
                            item_id=item_id,
                            payload=dict(payload),
                            revision=entry.revision,
                            created_at=item[\"created_at\"],
                            updated_at=item[\"updated_at\"],
                        )
                raise ValueError(f\"Item {item_id} not found in queue {queue_scope}\")

    def delete_item(
        self,
        *,
        queue_scope: str,
        item_id: str,
        base_revision: int,
    ) -> None:
        \"\"\"Delete an item by item ID with revision gating.\"\"\"
        with self._lock:
            entry = self._queues.get(queue_scope)
            if entry is None:
                raise ValueError(f\"Queue {queue_scope} not found\")
            with entry.lock:
                if entry.revision != base_revision:
                    raise ValueError(
                        f\"Stale revision {base_revision}, current {entry.revision}\"
                    )
                entry.items = [
                    item for item in entry.items if item.get(\"item_id\") != item_id
                ]
                entry.revision += 1

    def reorder(
        self,
        *,
        queue_scope: str,
        item_ids: list[str],
        base_revision: int,
    ) -> None:
        \"\"\"Atomic reorder: supplied IDs must be exactly one permutation of current queue.\"\"\"
        with self._lock:
            entry = self._queues.get(queue_scope)
            if entry is None:
                raise ValueError(f\"Queue {queue_scope} not found\")
            with entry.lock:
                if entry.revision != base_revision:
                    raise ValueError(
                        f\"Stale revision {base_revision}, current {entry.revision}\"
                    )
                current_ids = [item[\"item_id\"] for item in entry.items]
                if sorted(item_ids) != sorted(current_ids):
                    raise ValueError(
                        \"Reorder item_ids must be exactly one permutation of current queue\"
                    )
                id_to_item = {item[\"item_id\"]: item for item in entry.items}
                entry.items = [id_to_item[iid] for iid in item_ids]
                entry.revision += 1

    def get_revision(self, queue_scope: str) -> int:
        \"\"\"Get the current revision of a queue.\"\"\"
        with self._lock:
            entry = self._queues.get(queue_scope)
            if entry is None:
                return 0
            with entry.lock:
                return entry.revision

    def changed_after(
        self,
        *,
        queue_scope: str,
        after_revision: int,
    ) -> list[str]:
        \"\"\"Return queue scopes that changed after a supplied revision.\"\"\"
        # For a single queue, return its ID if its revision > after_revision.
        # In a multi-queue implementation, this scans all queues.
        with self._lock:
            entry = self._queues.get(queue_scope)
            if entry is None:
                return []
            with entry.lock:
                if entry.revision > after_revision:
                    return [queue_scope]
                return []

    def acknowledge(
        self,
        *,
        queue_scope: str,
        item_id: str,
        canonical_event_id: str,
    ) -> None:
        \"\"\"Durable acknowledgement when submission enters canonical history.\"\"\"
        with self._lock:
            self._acknowledgements[item_id] = canonical_event_id
