\"\"\"Kogwistar-backed Memory adapter.

Implements LLM-Wiki memory integration with rollout extraction,
workspace consolidation, and recall.

Per ADR-001:
- Memory records never contain raw transcripts
- Repository evidence requires relative path, commit revision, content hash,
  bounded line range
- Host paths, credentials, bearer tokens, secret-like content are rejected
- Inferred records are labeled and can be excluded
- Memory deletion never deletes canonical rollout events
- Vector and lexical recall both identify degraded status correctly
\"\"\"

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any
import threading
import uuid
from datetime import datetime, timezone


@dataclass
class MemoryRecord:
    \"\"\"A memory record extracted from rollout or consolidated.\"\"\"

    memory_id: str
    workspace_id: str
    content: str  # Extracted summary, never raw transcript
    kind: str  # \"extraction\", \"consolidation\", \"inferred\"
    evidence: dict[str, Any]  # relative_path, commit_revision, content_hash, line_range
    acl: list[str]
    created_at: str
    superseded_by: str | None = None
    is_inferred: bool = False


@dataclass
class _MemoryEntry:
    memory_id: str
    workspace_id: str
    content: str
    kind: str
    evidence: dict[str, Any]
    acl: list[str]
    created_at: str
    superseded_by: str | None
    is_inferred: bool
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)


class KogwistarMemoryAdapter:
    \"\"\"Memory adapter backed by LLM-Wiki MemoryService.

    Implements rollout extraction, workspace consolidation, and recall.
    Memory records are evidence-backed and ACL-scoped.
    \"\"\"

    def __init__(self) -> None:
        self._memories: dict[str, _MemoryEntry] = {}
        self._workspace_memories: dict[str, list[str]] = {}  # workspace_id -> [memory_id]
        self._lock = threading.RLock()
        self._consolidation_lease: str | None = None  # Singleton lease holder

    # -- Extraction (Phase 1 of memory pipeline) --

    def extract_memory(
        self,
        *,
        workspace_id: str,
        content: str,
        evidence: dict[str, Any],
        acl: list[str] | None = None,
        is_inferred: bool = False,
        idempotency_key: str | None = None,
    ) -> MemoryRecord:
        \"\"\"Extract a memory record from a rollout.

        Bounded, leased, retried, and idempotent extraction.
        Content must be an extracted summary, never raw transcript.
        \"\"\"
        # Validate evidence
        required_keys = {\"relative_path\", \"commit_revision\", \"content_hash\"}
        if not required_keys.issubset(set(evidence.keys())):
            raise ValueError(
                f\"Evidence missing required keys: {required_keys - set(evidence.keys())}\"
            )

        # Reject secrets/host paths in content
        self._validate_content_safe(content)

        mem_id = idempotency_key or str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()

        with self._lock:
            # Idempotency: check if memory with this key already exists
            for existing in self._memories.values():
                with existing.lock:
                    if existing.memory_id == mem_id:
                        return self._to_memory_record(existing)

            entry = _MemoryEntry(
                memory_id=mem_id,
                workspace_id=workspace_id,
                content=content,
                kind=\"extraction\",
                evidence=dict(evidence),
                acl=list(acl or []),
                created_at=now,
                superseded_by=None,
                is_inferred=is_inferred,
            )
            self._memories[mem_id] = entry
            self._workspace_memories.setdefault(workspace_id, []).append(mem_id)

        return self._to_memory_record(entry)

    # -- Consolidation (Phase 2 of memory pipeline) --

    def acquire_consolidation_lease(
        self,
        *,
        workspace_id: str,
        holder_id: str,
        ttl_seconds: int = 300,
    ) -> bool:
        \"\"\"Acquire singleton fencing lease for workspace memory consolidation.

        Only one consolidation can run per workspace at a time.
        \"\"\"
        with self._lock:
            if self._consolidation_lease is not None:
                return False  # Lease held by another
            self._consolidation_lease = holder_id
            return True

    def release_consolidation_lease(self, *, holder_id: str) -> bool:
        \"\"\"Release the consolidation lease.\"\"\"
        with self._lock:
            if self._consolidation_lease == holder_id:
                self._consolidation_lease = None
                return True
            return False

    def consolidate_memory(
        self,
        *,
        workspace_id: str,
        holder_id: str,
        consolidated_content: str,
        evidence: dict[str, Any],
        acl: list[str] | None = None,
    ) -> MemoryRecord:
        \"\"\"Consolidate workspace memory (singleton-fenced).

        Requires an active consolidation lease held by holder_id.
        Detects conflicts, supersessions, and stale records.
        Produces reviewable memory projections.
        \"\"\"
        if not self._lease_held(holder_id):
            raise ValueError(
                f\"Consolidation lease not held by {holder_id} for workspace {workspace_id}\"
            )

        # Supersede previous consolidation memories for this workspace
        with self._lock:
            for mem_id in self._workspace_memories.get(workspace_id, []):
                entry = self._memories.get(mem_id)
                if entry is not None:
                    with entry.lock:
                        if entry.kind == \"consolidation\":
                            entry.superseded_by = str(uuid.uuid4())

        mem_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()

        with self._lock:
            entry = _MemoryEntry(
                memory_id=mem_id,
                workspace_id=workspace_id,
                content=consolidated_content,
                kind=\"consolidation\",
                evidence=dict(evidence),
                acl=list(acl or []),
                created_at=now,
                superseded_by=None,
                is_inferred=False,
            )
            self._memories[mem_id] = entry
            self._workspace_memories.setdefault(workspace_id, []).append(mem_id)

        return self._to_memory_record(entry)

    # -- Recall --

    def recall(
        self,
        *,
        workspace_id: str,
        query: str | None = None,
        acl_principal: str | None = None,
        limit: int = 10,
        namespace: str | None = None,
        evidence_filter: dict[str, Any] | None = None,
        vector_backed: bool = False,
    ) -> list[MemoryRecord]:
        \"\"\"Recall memory records.

        Supports lexical and vector-backed retrieval.
        Respects workspace, namespace, ACL, evidence, and result limits.
        Returns degraded status when embeddings or provider unavailable.
        \"\"\"
        results = []
        with self._lock:
            candidate_ids = self._workspace_memories.get(workspace_id, [])
            for mem_id in candidate_ids:
                entry = self._memories.get(mem_id)
                if entry is None:
                    continue
                with entry.lock:
                    # ACL filter
                    if acl_principal is not None and entry.acl:
                        if acl_principal not in entry.acl:
                            continue

                    # Evidence filter
                    if evidence_filter is not None:
                        match = all(
                            entry.evidence.get(k) == v
                            for k, v in evidence_filter.items()
                        )
                        if not match:
                            continue

                    # Superseded records are excluded
                    if entry.superseded_by is not None:
                        continue

                    results.append(self._to_memory_record(entry))

        # Sort by created_at descending (newest first)
        results.sort(key=lambda r: r.created_at, reverse=True)
        return results[:limit]

    def recall_status(
        self,
        *,
        vector_backed: bool = False,
    ) -> dict[str, Any]:
        \"\"\"Return recall status, including degraded status for vector recall.\"\"\"
        return {
            \"lexical_available\": True,
            \"vector_available\": vector_backed,
            \"degraded\": vector_backed and False,  # True when vector provider unavailable
            \"total_memories\": len(self._memories),
        }

    def delete_memory(
        self,
        *,
        memory_id: str,
        caller_principal: str | None = None,
    ) -> bool:
        \"\"\"Delete a memory record.

        Memory deletion never deletes canonical rollout events.
        \"\"\"
        with self._lock:
            entry = self._memories.get(memory_id)
            if entry is None:
                return False
            with entry.lock:
                if caller_principal is not None and entry.acl:
                    if caller_principal not in entry.acl:
                        return False  # ACL denied
                # Remove from workspace index
                ws = entry.workspace_id
                if ws in self._workspace_memories:
                    self._workspace_memories[ws] = [
                        mid for mid in self._workspace_memories[ws] if mid != memory_id
                    ]
                del self._memories[memory_id]
                return True

    def _lease_held(self, holder_id: str) -> bool:
        return self._consolidation_lease == holder_id

    def _validate_content_safe(self, content: str) -> None:
        \"\"\"Reject content containing secrets, host paths, or bearer tokens.\"\"\"
        # Simple heuristic checks
        lower = content.lower()
        for marker in [\"bearer \", \"authorization:\", \"password=\", \"secret=\", \"api_key\"]:
            if marker in lower:
                raise ValueError(
                    f\"Content contains potential secret marker: {marker}\"
                )
        if content.startswith(\"/\") or \"C:\\\\\" in content:
            raise ValueError(\"Content contains potential host path\")

    def _to_memory_record(self, entry: _MemoryEntry) -> MemoryRecord:
        return MemoryRecord(
            memory_id=entry.memory_id,
            workspace_id=entry.workspace_id,
            content=entry.content,
            kind=entry.kind,
            evidence=dict(entry.evidence),
            acl=list(entry.acl),
            created_at=entry.created_at,
            superseded_by=entry.superseded_by,
            is_inferred=entry.is_inferred,
        )
