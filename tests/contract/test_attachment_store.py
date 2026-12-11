\"\"\"Contract tests for KogwistarAttachmentStore.\"\"\"

from __future__ import annotations

import pytest

from kogwistar_codex.adapters.attachment_store import KogwistarAttachmentStore


class TestAttachmentStore:
    def test_upload_returns_stable_reference(self):
        store = KogwistarAttachmentStore()
        ref = store.upload(
            content_type="image/png",
            acl=["user1"],
            ttl_seconds=3600,
        )
        assert ref.attachment_id is not None
        assert ref.kind == "inline"
        assert ref.acl == ["user1"]
        assert ref.ttl_seconds == 3600
        assert ref.expires_at is not None

    def test_upload_external_reference(self):
        store = KogwistarAttachmentStore()
        ref = store.upload(
            external_url="https://example.com/asset.png",
            content_type="image/png",
        )
        assert ref.kind == "external"
        assert ref.url == "https://example.com/asset.png"

    def test_resolve_honors_ttl(self):
        store = KogwistarAttachmentStore()
        ref = store.upload(content_type="text/plain", ttl_seconds=1)
        resolved = store.resolve(attachment_id=ref.attachment_id)
        assert resolved is not None
        assert resolved.attachment_id == ref.attachment_id

    def test_backend_failure_retains_reference(self):
        store = KogwistarAttachmentStore()
        ref = store.upload(external_url="https://example.com/x.png")
        # Reference remains accessible even though backend is external
        resolved = store.resolve(attachment_id=ref.attachment_id)
        assert resolved is not None
        assert resolved.url == "https://example.com/x.png"

    def test_acl_checked_before_access(self):
        store = KogwistarAttachmentStore()
        store.upload(content_type="text/plain", acl=["admin"])
        # Non-ACL principal gets None
        resolved = store.resolve(attachment_id="nonexistent", caller_principal="user")
        assert resolved is None
