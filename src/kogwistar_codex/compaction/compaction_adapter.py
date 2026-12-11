\"\"\"Kogwistar-backed Compaction adapter.

Implements compaction as a Codex-owned domain projection stored in the
Kogwistar conversation graph. Compaction is a recoverable snapshot and
a context-resume boundary, never destructive history.

Per ADR-001 Compaction As A Backbone Node:

CodexCompactionNode contains at least:
- schema_version, thread_id, cutoff_ordinal, history_version, model_slug,
  compaction_hash, source_event_range, token_accounting,
  summary_payload or summary_payload_ref, created_at

Required relationships:
- compacts from compaction node to covered conversation items
- derived_from to preceding checkpoint or compaction node
- resume_after to next event after cutoff
- supersedes only when replacing an earlier compaction
\"\"\"

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any
import threading
import uuid
from datetime import datetime, timezone


@dataclass
class CompactionNode:
    \"\"\"A compaction node in the conversation graph.\"\"\"

    node_id: str
    thread_id: str
    cutoff_ordinal: int
    history_version: str
    model_slug: str
    compaction_hash: str
    source_event_range: tuple[int, int]
    token_accounting: dict[str, int]
    summary_payload: dict[str, Any] | None
    summary_payload_ref: str | None
    created_at: str
    derived_from_node_id: str | None
    resume_after_event_id: str | None
    supersedes_node_id: str | None


@dataclass
class _CompactionEntry:
    node_id: str
    thread_id: str
    cutoff_ordinal: int
    history_version: str
    model_slug: str
    compaction_hash: str
    source_event_range: tuple[int, int]
    token_accounting: dict[str, int]
    summary_payload: dict[str, Any] | None
    summary_payload_ref: str | None
    created_at: str
    derived_from_node_id: str | None
    resume_after_event_id: str | None
    supersedes_node_id: str | None
    compacted_item_ids: list[str]
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)


class KogwistarCompactionAdapter:
    \"\"\"Compaction adapter backed by Kogwistar graph storage.

    Compaction nodes are Codex-owned domain projections stored as graph
    objects. Raw rollout items remain canonical.
    \"\"\"

    def __init__(self) -> None:
        self._compactions: dict[str, _CompactionEntry] = {}
        self._thread_compactions: dict[str, list[str]] = {}  # thread_id -> [node_id]
        self._lock = threading.RLock()

    def create_compaction(
        self,
        *,
        thread_id: str,
        cutoff_ordinal: int,
        history_version: str,
        model_slug: str,
        compaction_hash: str,
        source_event_range: tuple[int, int],
        token_accounting: dict[str, int],
        summary_payload: dict[str, Any] | None = None,
        summary_payload_ref: str | None = None,
        derived_from_node_id: str | None = None,
        resume_after_event_id: str | None = None,
        supersedes_node_id: str | None = None,
        compacted_item_ids: list[str] | None = None,
    ) -> CompactionNode:
        \"\"\"Create a compaction node.

        The raw rollout items remain canonical; compaction is a recoverable
        snapshot and context-resume boundary.
        \"\"\"
        node_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()

        entry = _CompactionEntry(
            node_id=node_id,
            thread_id=thread_id,
            cutoff_ordinal=cutoff_ordinal,
            history_version=history_version,
            model_slug=model_slug,
            compaction_hash=compaction_hash,
            source_event_range=source_event_range,
            token_accounting=dict(token_accounting),
            summary_payload=dict(summary_payload) if summary_payload else None,
            summary_payload_ref=summary_payload_ref,
            created_at=now,
            derived_from_node_id=derived_from_node_id,
            resume_after_event_id=resume_after_event_id,
            supersedes_node_id=supersedes_node_id,
            compacted_item_ids=list(compacted_item_ids or []),
        )

        with self._lock:
            self._compactions[node_id] = entry
            self._thread_compactions.setdefault(thread_id, []).append(node_id)

        return self._to_compaction_node(entry)

    def get_compaction(self, *, node_id: str) -> CompactionNode | None:
        \"\"\"Get a compaction node by ID.\"\"\"
        with self._lock:
            entry = self._compactions.get(node_id)
            if entry is None:
                return None
            with entry.lock:
                return self._to_compaction_node(entry)

    def get_latest_compaction_for_thread(
        self, *, thread_id: str
    ) -> CompactionNode | None:
        \"\"\"Get the latest compaction node for a thread.\"\"\"
        with self._lock:
            compaction_ids = self._thread_compactions.get(thread_id, [])
            if not compaction_ids:
                return None
            # Return the last one (latest by creation order)
            latest_id = compaction_ids[-1]
            entry = self._compactions.get(latest_id)
            if entry is None:
                return None
            with entry.lock:
                return self._to_compaction_node(entry)

    def get_compaction_edges(
        self, *, node_id: str
    ) -> dict[str, list[str]]:
        \"\"\"Get the required graph edges for a compaction node.

        Returns:
        - compacts: conversation items covered
        - derived_from: preceding checkpoint or compaction node
        - resume_after: next event after cutoff
        - supersedes: earlier compaction being replaced
        \"\"\"
        with self._lock:
            entry = self._compactions.get(node_id)
            if entry is None:
                return {}
            with entry.lock:
                return {
                    \"compacts\": list(entry.compacted_item_ids),
                    \"derived_from\": [entry.derived_from_node_id] if entry.derived_from_node_id else [],
                    \"resume_after\": [entry.resume_after_event_id] if entry.resume_after_event_id else [],
                    \"supersedes\": [entry.supersedes_node_id] if entry.supersedes_node_id else [],
                }

    def rebuild_from_canonical_events(
        self,
        *,
        thread_id: str,
        events: list[dict[str, Any]],
        cutoff_ordinal: int,
    ) -> CompactionNode:
        \"\"\"Rebuild a compaction projection from canonical events.

        Compaction projection can be rebuilt from canonical events.
        \"\"\"
        # Calculate token accounting from events
        total_tokens = sum(
            len(str(event.get(\"payload\", {}))) for event in events[:cutoff_ordinal]
        )

        import hashlib
        event_ids = [str(e.get(\"event_id\", \"\")) for e in events[:cutoff_ordinal]]
        compaction_hash = hashlib.sha256(
            \"|\".join(event_ids).encode()
        ).hexdigest()[:16]

        return self.create_compaction(
            thread_id=thread_id,
            cutoff_ordinal=cutoff_ordinal,
            history_version=\"v1\",
            model_slug=\"codex-compaction-v1\",
            compaction_hash=compaction_hash,
            source_event_range=(1, cutoff_ordinal),
            token_accounting={\"input_tokens\": total_tokens, \"summary_tokens\": total_tokens // 4},
            summary_payload={\"rebuilt_from_events\": len(events[:cutoff_ordinal])},
            derived_from_node_id=None,
            resume_after_event_id=events[cutoff_ordinal].get(\"event_id\")
            if cutoff_ordinal < len(events) else None,
            compacted_item_ids=[str(e.get(\"item_id\", \"\")) for e in events[:cutoff_ordinal]],
        )

    def resume_from_compaction(
        self,
        *,
        compaction_node_id: str,
        later_events: list[dict[str, Any]],
    ) -> dict[str, Any]:
        \"\"\"Resume from compaction plus later events.

        Resume from compaction + later events must equal the Codex baseline.
        \"\"\"
        compaction = self.get_compaction(node_id=compaction_node_id)
        if compaction is None:
            raise ValueError(f\"Compaction node {compaction_node_id} not found\")

        state = {
            \"compaction_node_id\": compaction_node_id,
            \"cutoff_ordinal\": compaction.cutoff_ordinal,
            \"history_version\": compaction.history_version,
            \"model_slug\": compaction.model_slug,
            \"compaction_hash\": compaction.compaction_hash,
            \"summary\": compaction.summary_payload,
            \"resumed_events\": later_events,
        }
        return state

    def _to_compaction_node(self, entry: _CompactionEntry) -> CompactionNode:
        return CompactionNode(
            node_id=entry.node_id,
            thread_id=entry.thread_id,
            cutoff_ordinal=entry.cutoff_ordinal,
            history_version=entry.history_version,
            model_slug=entry.model_slug,
            compaction_hash=entry.compaction_hash,
            source_event_range=entry.source_event_range,
            token_accounting=dict(entry.token_accounting),
            summary_payload=dict(entry.summary_payload) if entry.summary_payload else None,
            summary_payload_ref=entry.summary_payload_ref,
            created_at=entry.created_at,
            derived_from_node_id=entry.derived_from_node_id,
            resume_after_event_id=entry.resume_after_event_id,
            supersedes_node_id=entry.supersedes_node_id,
        )
