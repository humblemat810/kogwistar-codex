\"\"\"Contract tests for CheckpointedStateRuntime.\"\"\"

from __future__ import annotations

import pytest

from kogwistar_codex.adapters.state_runtime import (
    CheckpointedStateRuntime,
    ProjectionConflictError,
)


class TestStateRuntime:
    def test_checkpoint_restore(self):
        rt = CheckpointedStateRuntime()
        rev = rt.checkpoint_projection(
            namespace="codex.thread.v1",
            key="t1",
            state={"items": [], "metadata": {}},
            base_revision="genesis",
        )
        result = rt.restore_projection(namespace="codex.thread.v1", key="t1")
        assert result is not None
        state, restoration_rev = result
        assert state["items"] == []
        assert restoration_rev == rev

    def test_apply_state_delta(self):
        rt = CheckpointedStateRuntime()
        rev = rt.checkpoint_projection(
            namespace="codex.state.v1",
            key="s1",
            state={"count": 0},
            base_revision="g",
        )
        new_rev = rt.apply_state_delta(
            namespace="codex.state.v1",
            key="s1",
            delta={"count": 1},
            base_revision=rev,
        )
        assert new_rev != rev
        result = rt.restore_projection(namespace="codex.state.v1", key="s1")
        assert result is not None
        assert result[0]["count"] == 1

    def test_publish_snapshot_cas_rejects_stale(self):
        rt = CheckpointedStateRuntime()
        rev = rt.checkpoint_projection(
            namespace="codex.state.v1",
            key="s2",
            state={"v": 1},
            base_revision="g",
        )
        # Publish with current revision works
        new_rev = rt.publish_snapshot(
            namespace="codex.state.v1",
            key="s2",
            state={"v": 2},
            expected_revision=rev,
        )
        assert new_rev != rev
        # Publish with stale revision fails
        with pytest.raises(ProjectionConflictError):
            rt.publish_snapshot(
                namespace="codex.state.v1",
                key="s2",
                state={"v": 3},
                expected_revision=rev,
            )
