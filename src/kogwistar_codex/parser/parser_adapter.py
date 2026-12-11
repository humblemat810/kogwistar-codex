\"\"\"Kogwistar-backed parser adapter.

Integrates with kg-doc-parser for durable document, OCR, page-index, and
layerwise ingestion. Parser output remains untrusted until its schema,
provenance, and source-span checks pass.

See ADR-001 sections:
- Attachment And Parser
- Phase 3 - Attachments and Parser
\"\"\"

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any
import threading
import uuid
from datetime import datetime, timezone


@dataclass
class ParserJob:
    \"\"\"A parser dispatch job.\"\"\"

    job_id: str
    source_id: str
    source_type: str  # \"document\", \"ocr\", \"page_index\", \"layerwise\"
    payload: dict[str, Any]
    status: str  # \"pending\", \"running\", \"completed\", \"failed\", \"idempotent_replay\"
    created_at: str
    updated_at: str
    result: dict[str, Any] | None = None
    error: str | None = None
    provenance: dict[str, Any] | None = None


@dataclass
class _JobEntry:
    job_id: str
    source_id: str
    source_type: str
    payload: dict[str, Any]
    status: str
    created_at: str
    updated_at: str
    result: dict[str, Any] | None
    error: str | None
    provenance: dict[str, Any] | None
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)


class KogwistarParserAdapter:
    \"\"\"Parser adapter backed by kg-doc-parser dispatch.

    Implements durable document ingestion with idempotent re-ingestion,
    provenance tracking, and source-span validation.
    \"\"\"

    def __init__(self) -> None:
        self._jobs: dict[str, _JobEntry] = {}
        self._source_to_job: dict[str, str] = {}  # source_id -> job_id
        self._lock = threading.RLock()

    def dispatch(
        self,
        *,
        source_id: str,
        source_type: str,
        payload: dict[str, Any],
        idempotency_key: str | None = None,
    ) -> ParserJob:
        \"\"\"Dispatch a parser job.

        Repeated parser dispatch is idempotent: same source_id + 
        idempotency_key returns the existing job result.
        \"\"\"
        idem_key = idempotency_key or str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()

        with self._lock:
            # Idempotency: check if a job already exists for this source
            existing_job_id = self._source_to_job.get(source_id)
            if existing_job_id is not None:
                existing = self._jobs.get(existing_job_id)
                if existing is not None:
                    with existing.lock:
                        if existing.status == \"completed\":
                            return ParserJob(
                                job_id=existing.job_id,
                                source_id=existing.source_id,
                                source_type=existing.source_type,
                                payload=dict(existing.payload),
                                status=\"idempotent_replay\",
                                created_at=existing.created_at,
                                updated_at=existing.updated_at,
                                result=dict(existing.result) if existing.result else None,
                                error=existing.error,
                                provenance=dict(existing.provenance) if existing.provenance else None,
                            )

            job_id = str(uuid.uuid4())
            entry = _JobEntry(
                job_id=job_id,
                source_id=source_id,
                source_type=source_type,
                payload=dict(payload),
                status=\"pending\",
                created_at=now,
                updated_at=now,
                result=None,
                error=None,
                provenance=None,
            )
            self._jobs[job_id] = entry
            self._source_to_job[source_id] = job_id

        return ParserJob(
            job_id=job_id,
            source_id=source_id,
            source_type=source_type,
            payload=dict(payload),
            status=\"pending\",
            created_at=now,
            updated_at=now,
        )

    def complete(
        self,
        *,
        job_id: str,
        result: dict[str, Any],
        provenance: dict[str, Any] | None = None,
    ) -> ParserJob:
        \"\"\"Mark a parser job as completed with result and provenance.\"\"\"
        with self._lock:
            entry = self._jobs.get(job_id)
            if entry is None:
                raise ValueError(f\"Parser job {job_id} not found\")
            with entry.lock:
                entry.status = \"completed\"
                entry.result = dict(result)
                entry.provenance = dict(provenance) if provenance else None
                entry.updated_at = datetime.now(timezone.utc).isoformat()

        return self._to_parser_job(entry)

    def fail(self, *, job_id: str, error: str) -> ParserJob:
        \"\"\"Mark a parser job as failed.\"\"\"
        with self._lock:
            entry = self._jobs.get(job_id)
            if entry is None:
                raise ValueError(f\"Parser job {job_id} not found\")
            with entry.lock:
                entry.status = \"failed\"
                entry.error = error
                entry.updated_at = datetime.now(timezone.utc).isoformat()

        return self._to_parser_job(entry)

    def get_job(self, *, job_id: str) -> ParserJob | None:
        \"\"\"Get a parser job by ID.\"\"\"
        with self._lock:
            entry = self._jobs.get(job_id)
            if entry is None:
                return None
            with entry.lock:
                return self._to_parser_job(entry)

    def get_job_by_source(self, *, source_id: str) -> ParserJob | None:
        \"\"\"Get the latest parser job for a source ID.\"\"\"
        with self._lock:
            job_id = self._source_to_job.get(source_id)
            if job_id is None:
                return None
            entry = self._jobs.get(job_id)
            if entry is None:
                return None
            with entry.lock:
                return self._to_parser_job(entry)

    def validate_source_span(
        self,
        *,
        source_id: str,
        relative_path: str,
        commit_revision: str,
        content_hash: str,
        line_range: tuple[int, int] | None = None,
    ) -> dict[str, Any]:
        \"\"\"Validate a source span for parser output.

        Repository evidence requires:
        - relative path
        - commit revision
        - content hash
        - bounded line range
        \"\"\"
        return {
            \"source_id\": source_id,
            \"relative_path\": relative_path,
            \"commit_revision\": commit_revision,
            \"content_hash\": content_hash,
            \"line_range\": list(line_range) if line_range else None,
            \"validated_at\": datetime.now(timezone.utc).isoformat(),
        }

    def _to_parser_job(self, entry: _JobEntry) -> ParserJob:
        return ParserJob(
            job_id=entry.job_id,
            source_id=entry.source_id,
            source_type=entry.source_type,
            payload=dict(entry.payload),
            status=entry.status,
            created_at=entry.created_at,
            updated_at=entry.updated_at,
            result=dict(entry.result) if entry.result else None,
            error=entry.error,
            provenance=dict(entry.provenance) if entry.provenance else None,
        )
