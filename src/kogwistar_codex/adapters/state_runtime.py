\"\"\"Kogwistar-backed StateRuntime adapter.

Implements the StateRuntimeTrait using checkpointed named projections.
State recovery uses checkpoint + subsequent deltas:
checkpoint or compaction snapshot + subsequent canonical events
/ state updates = recovered state.

Per ADR-001, the adapter must add:
- codex.thread.v1 projection schema
- codex.state.v1 projection schema
- Snapshot schema migration rules
- Rebuild-from-event behavior when projection schema is incompatible
- Projection conflict error preventing older writer from publishing
\"\"\"

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any
import threading
import uuid


@dataclass
class _ProjectionEntry:
    namespace: str
    key: str
    state: dict[str, Any]
    revision: str
    schema_version: int
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)


class ProjectionConflictError(Exception):
    \"\"\"Raised when an older writer attempts to publish a stale snapshot.\"\"\"


class CheckpointedStateRuntime:
    \"\"\"StateRuntime backed by checkpointed named projections.

    Implements StateRuntimeTrait with in-memory backend.
    SQLite and PostgreSQL backends share the same trait contract.
    \"\"\"

    PROJECTION_SCHEMAS = {
        \"codex.thread.v1\": 1,
        \"codex.state.v1\": 1,
    }

    def __init__(self) -> None:
        self._projections: dict[str, _ProjectionEntry] = {}
        self._lock = threading.RLock()

    def _projection_key(self, namespace: str, key: str) -> str:
        return f\"{namespace}:{key}\"

    def _validate_schema(self, namespace: str, key: str) -> None:
        \"\"\"Validate that the projection namespace/key has a known schema.\"\"\"
        full_key = f\"{namespace}:{key}\"
        if full_key not in self.PROJECTION_SCHEMAS:
            raise ValueError(
                f\"Unknown projection schema {full_key}. "
                f\"Known schemas: {sorted(self.PROJECTION_SCHEMAS)}\"
            )

    # -- StateRuntimeTrait implementation --

    def checkpoint_projection(
        self,
        *,
        namespace: str,
        key: str,
        state: dict[str, Any],
        base_revision: str,
    ) -> str:
        \"\"\"Create a checkpoint snapshot of a named projection.\"\"\"
        self._validate_schema(namespace, key)
        pk = self._projection_key(namespace, key)

        with self._lock:
            entry = self._projections.get(pk)
            if entry is None:
                entry = _ProjectionEntry(
                    namespace=namespace,
                    key=key,
                    state=dict(state),
                    revision=base_revision,
                    schema_version=self.PROJECTION_SCHEMAS[f\"{namespace}:{key}\"],
                )
                self._projections[pk] = entry
            else:
                with entry.lock:
                    entry.state = dict(state)
                    entry.revision = base_revision

            return entry.revision

    def restore_projection(
        self,
        *,
        namespace: str,
        key: str,
    ) -> tuple[dict[str, Any], str] | None:
        \"\"\"Restore a named projection from its last checkpoint.\"\"\"
        self._validate_schema(namespace, key)
        pk = self._projection_key(namespace, key)

        with self._lock:
            entry = self._projections.get(pk)
            if entry is None:
                return None
            with entry.lock:
                return (dict(entry.state), entry.revision)

    def apply_state_delta(
        self,
        *,
        namespace: str,
        key: str,
        delta: dict[str, Any],
        base_revision: str,
    ) -> str:
        \"\"\"Apply a state delta on top of the current projection.\"\"\"
        self._validate_schema(namespace, key)
        pk = self._projection_key(namespace, key)

        with self._lock:
            entry = self._projections.get(pk)
            if entry is None:
                entry = _ProjectionEntry(
                    namespace=namespace,
                    key=key,
                    state={},
                    revision=base_revision,
                    schema_version=self.PROJECTION_SCHEMAS[f\"{namespace}:{key}\"],
                )
                self._projections[pk] = entry

            with entry.lock:
                if entry.revision != base_revision:
                    raise ValueError(
                        f\"Stale base_revision {base_revision}, current {entry.revision}\"
                    )
                # Merge delta into state
                entry.state.update(delta)
                entry.revision = str(uuid.uuid4())
                return entry.revision

    def rebuild_from_events(
        self,
        *,
        namespace: str,
        key: str,
        events: list[dict[str, Any]],
    ) -> dict[str, Any]:
        \"\"\"Rebuild projection from canonical events when schema is incompatible.\"\"\"
        self._validate_schema(namespace, key)
        pk = self._projection_key(namespace, key)

        state: dict[str, Any] = {}
        for event in events:
            # Each event may carry a projection payload to merge
            payload = event.get(\"payload\", {})
            if isinstance(payload, dict):
                state.update(payload)

        with self._lock:
            entry = self._projections.get(pk)
            if entry is None:
                entry = _ProjectionEntry(
                    namespace=namespace,
                    key=key,
                    state=dict(state),
                    revision=str(uuid.uuid4()),
                    schema_version=self.PROJECTION_SCHEMAS[f\"{namespace}:{key}\"],
                )
                self._projections[pk] = entry
            else:
                with entry.lock:
                    entry.state = dict(state)
                    entry.revision = str(uuid.uuid4())

            return dict(state)

    def publish_snapshot(
        self,
        *,
        namespace: str,
        key: str,
        snapshot: dict[str, Any],
        expected_revision: str,
    ) -> str:
        \"\"\"Publish a snapshot with compare-and-swap.

        Rejects stale writers: if expected_revision does not match the
        current projection revision, raises ProjectionConflictError.
        \"\"\"
        self._validate_schema(namespace, key)
        pk = self._projection_key(namespace, key)

        with self._lock:
            entry = self._projections.get(pk)
            if entry is None:
                raise ValueError(
                    f\"Projection {pk} not found; checkpoint first\"
                )
            with entry.lock:
                if entry.revision != expected_revision:
                    raise ProjectionConflictError(
                        f\"Projection conflict: expected revision {expected_revision}, "
                        f\"current {entry.revision}\"
                    )
                entry.state = dict(snapshot)
                entry.revision = str(uuid.uuid4())
                return entry.revision
