\"\"\"Feature flags for workspace-scoped cutover gates.

Per ADR-001: The replacement occurs through versioned adapters and
workspace-scoped feature flags. Legacy storage remains available until
every cutover gate passes.
\"\"\"

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any
import threading


@dataclass
class FeatureFlag:
    \"\"\"A workspace-scoped feature flag.\"\"\"

    name: str
    enabled: bool
    workspace_ids: set[str]
    description: str
    rollback_path: str


class FeatureFlags:
    \"\"\"Workspace-scoped feature flags for ADR-001 cutover gates.\"\"\"

    FLAGS = {
        \"kogwistar-thread-store\": FeatureFlag(
            name=\"kogwistar-thread-store\",
            enabled=False,
            workspace_ids=set(),
            description=\"Use KogwistarThreadStore for canonical thread history\",
            rollback_path=\"legacy_sqlite_thread_store\",
        ),
        \"kogwistar-agent-graph-store\": FeatureFlag(
            name=\"kogwistar-agent-graph-store\",
            enabled=False,
            workspace_ids=set(),
            description=\"Use KogwistarAgentGraphStore for agent topology\",
            rollback_path=\"legacy_memory_agent_graph_store\",
        ),
        \"kogwistar-queue-store\": FeatureFlag(
            name=\"kogwistar-queue-store\",
            enabled=False,
            workspace_ids=set(),
            description=\"Use KogwistarQueueStore for pending input queues\",
            rollback_path=\"legacy_inbox_queue_store\",
        ),
        \"kogwistar-state-runtime\": FeatureFlag(
            name=\"kogwistar-state-runtime\",
            enabled=False,
            workspace_ids=set(),
            description=\"Use CheckpointedStateRuntime for state projections\",
            rollback_path=\"legacy_sqlite_state_runtime\",
        ),
        \"kogwistar-attachment-store\": FeatureFlag(
            name=\"kogwistar-attachment-store\",
            enabled=False,
            workspace_ids=set(),
            description=\"Use KogwistarAttachmentStore for attachments\",
            rollback_path=\"legacy_file_attachment_store\",
        ),
        \"kogwistar-parser\": FeatureFlag(
            name=\"kogwistar-parser\",
            enabled=False,
            workspace_ids=set(),
            description=\"Use KogwistarParserAdapter for document ingestion\",
            rollback_path=\"legacy_local_parser\",
        ),
        \"kogwistar-memory\": FeatureFlag(
            name=\"kogwistar-memory\",
            enabled=False,
            workspace_ids=set(),
            description=\"Use KogwistarMemoryAdapter for project memory\",
            rollback_path=\"legacy_local_memory\",
        ),
        \"kogwistar-compaction\": FeatureFlag(
            name=\"kogwistar-compaction\",
            enabled=False,
            workspace_ids=set(),
            description=\"Use KogwistarCompactionAdapter for compaction nodes\",
            rollback_path=\"legacy_local_compaction\",
        ),
        \"kogwistar-agent-governance\": FeatureFlag(
            name=\"kogwistar-agent-governance\",
            enabled=False,
            workspace_ids=set(),
            description=\"Use KogwistarAgentGovernanceAdapter for governed execution\",
            rollback_path=\"legacy_direct_execution\",
        ),
        \"kogwistar-orchestration\": FeatureFlag(
            name=\"kogwistar-orchestration\",
            enabled=False,
            workspace_ids=set(),
            description=\"Optional: Replace Codex orchestration with Kogwistar Agent/Core\",
            rollback_path=\"legacy_codex_orchestration\",
        ),
    }

    def __init__(self) -> None:
        self._lock = threading.RLock()

    def is_enabled(self, flag_name: str, workspace_id: str | None = None) -> bool:
        \"\"\"Check if a feature flag is enabled for a workspace.\"\"\"
        with self._lock:
            flag = self.FLAGS.get(flag_name)
            if flag is None:
                return False
            if not flag.enabled:
                return False
            if workspace_id is not None and workspace_id not in flag.workspace_ids:
                return False
            return True

    def enable_for_workspace(
        self,
        *,
        flag_name: str,
        workspace_id: str,
    ) -> bool:
        \"\"\"Enable a feature flag for a workspace.\"\"\"
        with self._lock:
            flag = self.FLAGS.get(flag_name)
            if flag is None:
                return False
            flag.enabled = True
            flag.workspace_ids.add(workspace_id)
            return True

    def disable_for_workspace(
        self,
        *,
        flag_name: str,
        workspace_id: str,
    ) -> bool:
        \"\"\"Disable a feature flag for a workspace (rollback).\"\"\"
        with self._lock:
            flag = self.FLAGS.get(flag_name)
            if flag is None:
                return False
            flag.workspace_ids.discard(workspace_id)
            if not flag.workspace_ids:
                flag.enabled = False
            return True

    def get_rollback_path(self, flag_name: str) -> str | None:
        \"\"\"Get the rollback path for a feature flag.\"\"\"
        with self._lock:
            flag = self.FLAGS.get(flag_name)
            if flag is None:
                return None
            return flag.rollback_path

    def list_flags(self) -> dict[str, FeatureFlag]:
        \"\"\"List all feature flags.\"\"\"
        with self._lock:
            return dict(self.FLAGS)
