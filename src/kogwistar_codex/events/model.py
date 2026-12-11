\"\"\"Canonical event model for Kogwistar-backed Codex substrate.

Every durable Codex mutation becomes an immutable event before it becomes a
graph projection. See ADR-001 section \"Canonical Event Model\".
\"\"\"

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
import uuid


@dataclass(frozen=True)
class CanonicalEvent:
    \"\"\"An immutable canonical event stored before graph projection.

    Required event fields per ADR-001:

    - event_id: stable across retries
    - workspace_id: owning workspace
    - thread_id: owning thread
    - ordinal: strictly monotonic within a thread
    - kind: event kind discriminator
    - schema_version: event schema version
    - base_revision: state revision against which the mutation was proposed
    - payload: canonical Codex value (not reduced to summary)
    - created_at: event creation timestamp
    - principal_id: actor who caused the event
    - idempotency_key: stable across retries for idempotent writes
    - correlation_id: links related events across workflows
    - causation_id: identifies the prior event this event responds to
    \"\"\"

    event_id: str
    workspace_id: str
    thread_id: str
    ordinal: int
    kind: str
    schema_version: int
    base_revision: str
    payload: dict[str, Any]
    created_at: datetime
    principal_id: str
    idempotency_key: str
    correlation_id: str
    causation_id: str

    @classmethod
    def new(
        cls,
        *,
        workspace_id: str,
        thread_id: str,
        ordinal: int,
        kind: str,
        base_revision: str,
        payload: dict[str, Any],
        principal_id: str,
        correlation_id: str | None = None,
        causation_id: str | None = None,
        idempotency_key: str | None = None,
        schema_version: int = 1,
        created_at: datetime | None = None,
    ) -> \"CanonicalEvent\":
        \"\"\"Create a new canonical event with generated IDs where not supplied.\"\"\"
        now = created_at or datetime.now(timezone.utc)
        return cls(
            event_id=idempotency_key or str(uuid.uuid4()),
            workspace_id=workspace_id,
            thread_id=thread_id,
            ordinal=ordinal,
            kind=kind,
            schema_version=schema_version,
            base_revision=base_revision,
            payload=dict(payload),
            created_at=now,
            principal_id=principal_id,
            idempotency_key=idempotency_key or str(uuid.uuid4()),
            correlation_id=correlation_id or str(uuid.uuid4()),
            causation_id=causation_id or str(uuid.uuid4()),
        )

    def to_record(self) -> dict[str, Any]:
        \"\"\"Serialize to a plain dict for persistence.\"\"\"
        return {
            \"event_id\": self.event_id,
            \"workspace_id\": self.workspace_id,
            \"thread_id\": self.thread_id,
            \"ordinal\": self.ordinal,
            \"kind\": self.kind,
            \"schema_version\": self.schema_version,
            \"base_revision\": self.base_revision,
            \"payload\": self.payload,
            \"created_at\": self.created_at.isoformat(),
            \"principal_id\": self.principal_id,
            \"idempotency_key\": self.idempotency_key,
            \"correlation_id\": self.correlation_id,
            \"causation_id\": self.causation_id,
        }

    @classmethod
    def from_record(cls, record: dict[str, Any]) -> \"CanonicalEvent\":
        \"\"\"Deserialize from a plain dict record.\"\"\"
        return cls(
            event_id=record[\"event_id\"],
            workspace_id=record[\"workspace_id\"],
            thread_id=record[\"thread_id\"],
            ordinal=record[\"ordinal\"],
            kind=record[\"kind\"],
            schema_version=record[\"schema_version\"],
            base_revision=record[\"base_revision\"],
            payload=record[\"payload\"],
            created_at=datetime.fromisoformat(record[\"created_at\"]),
            principal_id=record[\"principal_id\"],
            idempotency_key=record[\"idempotency_key\"],
            correlation_id=record[\"correlation_id\"],
            causation_id=record[\"causation_id\"],
        )
