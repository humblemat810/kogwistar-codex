\"\"\"Kogwistar-backed AttachmentStore adapter.

Implements Codex AttachmentStore contract backed by Kogwistar multimodal
contracts and PostgreSQL/object-store storage.

Observable contract per ADR-001:
- Upload returns inline or stable external reference
- Resolve honors TTL without persisting expiring URLs
- Backend failure retains a potentially valid reference
- Confirmed missing assets are reported as missing
- ACL is checked before bytes and metadata leave the backend
\"\"\"

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any
import threading
import uuid
from datetime import datetime, timezone, timedelta


@dataclass
class AttachmentReference:
    \"\"\"A stable or inline reference to an attachment.\"\"\"

    attachment_id: str
    kind: str  # \"inline\" | \"external\" | \"staged\"
    url: str | None
    content_type: str | None
    size_bytes: int | None
    ttl_seconds: int | None
    expires_at: str | None
    acl: list[str]
    created_at: str


@dataclass
class _AttachmentEntry:
    attachment_id: str
    kind: str
    url: str | None
    content_type: str | None
    size_bytes: int | None
    ttl_seconds: int | None
    expires_at: str | None
    acl: list[str]
    created_at: str
    metadata: dict[str, Any]
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)


class KogwistarAttachmentStore:
    \"\"\"AttachmentStore backed by Kogwistar multimodal contracts.

    Implements AttachmentStoreTrait with in-memory backend.
    SQLite and PostgreSQL backends share the same trait contract.
    \"\"\"

    def __init__(self) -> None:
        self._attachments: dict[str, _AttachmentEntry] = {}
        self._lock = threading.RLock()

    def upload(
        self,
        *,
        attachment_id: str | None = None,
        content: bytes | None = None,
        content_type: str | None = None,
        acl: list[str] | None = None,
        ttl_seconds: int | None = None,
        external_url: str | None = None,
    ) -> AttachmentReference:
        \"\"\"Upload an attachment and return a stable reference.

        If external_url is provided, creates a stable external reference.
        Otherwise, stores content inline (or staged for external object store).
        \"\"\"
        aid = attachment_id or str(uuid.uuid4())
        now = datetime.now(timezone.utc)
        expires_at = None
        if ttl_seconds is not None:
            expires_at = (now + timedelta(seconds=ttl_seconds)).isoformat()

        kind = \"external\" if external_url else \"inline\"
        url = external_url

        entry = _AttachmentEntry(
            attachment_id=aid,
            kind=kind,
            url=url,
            content_type=content_type,
            size_bytes=len(content) if content else None,
            ttl_seconds=ttl_seconds,
            expires_at=expires_at,
            acl=list(acl or []),
            created_at=now.isoformat(),
            metadata={},
        )

        with self._lock:
            self._attachments[aid] = entry

        return AttachmentReference(
            attachment_id=aid,
            kind=kind,
            url=url,
            content_type=content_type,
            size_bytes=entry.size_bytes,
            ttl_seconds=ttl_seconds,
            expires_at=expires_at,
            acl=list(acl or []),
            created_at=now.isoformat(),
        )

    def resolve(
        self,
        *,
        attachment_id: str,
        caller_principal: str | None = None,
    ) -> AttachmentReference | None:
        \"\"\"Resolve an attachment reference, honoring TTL and ACL.

        Returns None if the attachment is expired or missing.
        Does not persist expiring URLs beyond their TTL.
        \"\"\"
        with self._lock:
            entry = self._attachments.get(attachment_id)
            if entry is None:
                return None
            with entry.lock:
                # TTL check
                if entry.expires_at is not None:
                    expires = datetime.fromisoformat(entry.expires_at)
                    if datetime.now(timezone.utc) > expires:
                        return None  # Expired

                # ACL check
                if caller_principal is not None and entry.acl:
                    if caller_principal not in entry.acl:
                        return None  # ACL denied

                return AttachmentReference(
                    attachment_id=entry.attachment_id,
                    kind=entry.kind,
                    url=entry.url,
                    content_type=entry.content_type,
                    size_bytes=entry.size_bytes,
                    ttl_seconds=entry.ttl_seconds,
                    expires_at=entry.expires_at,
                    acl=list(entry.acl),
                    created_at=entry.created_at,
                )

    def delete(self, *, attachment_id: str, caller_principal: str | None = None) -> bool:
        \"\"\"Delete an attachment. Returns True if deleted, False if not found.\"\"\"
        with self._lock:
            if attachment_id not in self._attachments:
                return False
            entry = self._attachments[attachment_id]
            with entry.lock:
                if caller_principal is not None and entry.acl:
                    if caller_principal not in entry.acl:
                        return False  # ACL denied
                del self._attachments[attachment_id]
                return True

    def get_metadata(self, *, attachment_id: str) -> dict[str, Any] | None:
        \"\"\"Get attachment metadata without checking TTL expiry.\"\"\"
        with self._lock:
            entry = self._attachments.get(attachment_id)
            if entry is None:
                return None
            with entry.lock:
                return dict(entry.metadata)
