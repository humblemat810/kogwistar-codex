# Codex Core Replacement Tracklist

## Frozen Test Batch

The completed adapter slice contains 10 integration tests. `CODEX-06` adds an
explicitly scoped 4-test thread batch, 3-test lifecycle batch, 3-test
semantic-memory batch, and 4-test resume/recovery batch, for 24 tests total.
Three thread-discovery and three model-ID tests, one turn/item projection test,
two original-history tests, and two fork-preparation tests bring the total to
35; two fork-compaction, two inherited-fork, and two revert tests bring it to
41; two goal-state tests bring it to 43. New
two goal-accounting tests bring it to 45. New
two read-state tests bring it to 47. New
two project-state tests bring it to 49. New
two log-state tests bring it to 51. New
one log-maintenance test brings it to 52. New
two embedding-provider tests bring it to 54. New
two LLM-Wiki client tests bring it to 56. New
two memory-review/extraction tests bring it to 58. New
one memory-consolidation test brings it to 59. New
two parser-ingestion tests bring it to 61. New
two attachment-to-parser tests bring it to 63. Three
provider-mode tests bring it to 66. Six new state-runtime and
memory-governance tests bring it to 72. Two new state-governance tests
bring it to 74. Four new thread-section tests bring it to 78. Three new
memory-job tests bring it to 81. Three new phase-2 consolidation tests bring
it to 84. Three new startup-claim, usage-recording, and retention-pruning tests bring
it to 87. Four new stage-2 pipeline tests bring it to 91. Five new phase-2 worker orchestration
tests bring it to 96. Four new phase-1 worker orchestration tests bring it to
100. Five new startup pipeline orchestration tests bring it to 105. Seventeen
new memory-pipeline consumer tests bring it to 122. Three new
memory-provider-client tests bring it to 125. New tests after this freeze
require a
reproduced
regression or an explicit contract change.

The original-history slice freezes two tests before implementation:
`original_history_tail_after_and_range_freeze_fixed_positions` and
`original_history_rejects_invalid_roots_positions_and_archived_threads`.
Baseline: Codex's default `read_original_history` returns `Unsupported` for both.

The fork-preparation slice freezes two tests before implementation:
`prepare_fork_freezes_latest_and_turn_boundaries` and
`prepare_fork_rejects_invalid_sources_and_revalidates_deleted_source`.
Baseline: Codex's default `prepare_fork` returns `Unsupported` for both.

The fork-compaction slice freezes two tests before implementation:
`prepare_fork_recovers_compaction_preview_and_runtime_version` and
`prepare_fork_with_incomplete_compaction_keeps_full_replay`.
Baseline: preview recovery is unimplemented; full replay is the control.

The inherited-fork slice freezes two tests before implementation:
`prepare_fork_resolves_inherited_history_and_physical_boundaries` and
`prepare_fork_skips_empty_segments_and_rejects_foreign_bases`.
Baseline: non-root preparation returns `Unsupported` for both.

The revert slice freezes two tests before implementation:
`revert_creates_rollout_segments_and_hides_suffix_across_repeated_reverts` and
`revert_preserves_multi_agent_version_and_rejects_invalid_requests`.
Baseline: Codex's default `revert_thread` returns `Unsupported` for both.

The state-runtime goal slice freezes two tests before implementation:
`goal_snapshot_checkpoint_delta_matches_full_replay` and
`goal_delete_deferral_and_workspace_isolation_survive_replay`.
Baseline: `KogwistarGoalStore` is absent, so these selectors are not runnable.

The goal-accounting slice freezes two tests before implementation:
`goal_insert_update_and_expected_id_conflicts_match_codex` and
`goal_accounting_modes_apply_usage_and_budget_limits`.
Baseline: the accounting methods are absent, so these selectors are not runnable.

The read-state slice freezes two tests before implementation:
`read_state_conflicts_and_attention_dedupe_match_codex` and
`read_state_checkpoint_delta_recovers_without_materializing_missing_threads`.
Baseline: `KogwistarReadStateStore` is absent, so these selectors are not runnable.

The project-state slice freezes two tests before implementation:
`project_lifecycle_idempotency_move_and_delete_assignments` and
`project_list_recency_cursor_and_stale_checkpoint_replay`.
Baseline: `KogwistarProjectStore` is absent, so these selectors are not runnable.

The log-state slice freezes two tests before implementation:
`log_insert_query_filters_feedback_and_max_id` and
`log_partition_retention_and_stale_checkpoint_replay`.
Baseline: `KogwistarLogStore` is absent, so these selectors are not runnable.

The log-maintenance slice freezes one test before implementation:
`log_maintenance_pruning_is_idempotent_across_partitions`.
Baseline: `prune_logs` is absent, so this selector is not runnable.

The embedding-provider slice freezes two tests before implementation:
`openai_embedder_posts_authenticated_request_and_parses_vector` and
`openai_embedder_rejects_http_empty_non_numeric_and_timeout_failures`.
Baseline: the configurable constructor and empty-vector guard are absent.

The LLM-Wiki client slice freezes two tests before implementation:
`llm_wiki_client_recalls_and_captures_through_real_mcp_transport` and
`llm_wiki_client_surfaces_tool_and_transport_errors`.
Baseline: `LlmWikiMemoryClient` is absent, so these selectors are not runnable.

The memory-review/extraction slice freezes two tests before implementation:
`llm_wiki_client_review_forwards_filters_and_returns_records` and
`memory_pipeline_extracts_bounded_evidence_and_captures`.
Baseline: review and pipeline extraction are absent, so these selectors are not runnable.

The memory-consolidation slice freezes one test before implementation:
`memory_pipeline_consolidates_duplicate_evidence_records`.
Baseline: `consolidate_workspace` is absent, so this selector is not runnable.
During implementation, the real LLM-Wiki `MemoryRecord` contract exposed a
regression: review-only `memory_id` is forbidden on capture and can self-link.
The existing selector now asserts its removal; the denominator is unchanged.

The parser-ingestion slice freezes two tests before implementation:
`parser_ingest_persists_validated_graph_and_is_idempotent` and
`parser_ingest_rejects_tampered_source_spans_without_writes`.
Baseline: the pinned parser dependency and document adapter are absent.
The direct-crate baseline also reproduced a `libsqlite3-sys` native-link
conflict with Codex. The implementation therefore uses a pinned Rust worker
process and wire DTOs; selector semantics and the denominator are unchanged.
Evidence: the real worker and `InMemoryStore` pass repeated-ingest graph
cardinality checks, and a tampered source span fails before any graph write.

The attachment-to-parser slice freezes two tests before implementation:
`attachment_markdown_flows_into_parser_with_atomic_lineage` and
`attachment_parser_rejects_missing_and_non_markdown_without_writes`.
Baseline: Markdown document upload and attachment ingestion are absent.
Evidence: Markdown uploads persist as adapter-local document records whose
size and digest are re-verified on read, parsed roots link to their source
attachment through a `derived_from_attachment` edge, and missing or
non-Markdown attachments fail before any graph write.

The provider-mode slice freezes three tests before implementation:
`parser_ingest_fake_mode_stamps_parse_mode_and_is_idempotent`,
`parser_ingest_provider_mode_without_provider_config_fails_closed`, and
`parser_ingest_unknown_mode_rejected_without_writes`. Baseline: mode dispatch,
provider configuration plumbing, and the parse-mode provenance stamp are
absent, so the selectors do not compile.

The state-runtime completion slice freezes three tests before implementation:
`legacy_feedback_logs_parity_without_source_and_injected_source`,
`log_maintenance_scheduler_prunes_idempotently_and_close_stops_it`, and
`state_facade_serves_all_state_surfaces_across_restart`. Baseline:
`query_legacy_feedback_logs_for_threads` bails with "legacy log database is
not configured" instead of the upstream empty-vector parity when no legacy
database exists, no maintenance scheduler type exists, and no concrete
`StateRuntime` call-boundary facade exists, so the scheduler and facade
selectors do not compile.

The memory-governance slice freezes three tests before implementation:
`extraction_lease_and_idempotency_key_guard_duplicate_captures`,
`consolidation_singleton_fence_rejects_concurrent_and_stale_owners`, and
`memory_acl_gate_blocks_capture_and_deletion_tombstones_evidence`. Baseline:
the pipeline has no extraction leases, idempotency keys, consolidation
fencing, access gates, or deletion tombstones, so duplicate extraction,
concurrent consolidation, and ungated captures all proceed and the new
selectors do not compile.

The state-governance slice freezes two tests before implementation:
`guardian_feedback_retention_caps_match_codex_budgets` and
`remote_control_enrollment_upsert_preserves_enabled_and_toggles`. Baseline:
`KogwistarGuardianFeedback` and `KogwistarRemoteControl` are absent, so the
selectors do not compile.

The thread-section slice freezes four tests before implementation:
`thread_sections_crud_pagination_and_pinned_identities_match_codex`,
`thread_section_moves_use_gap_positions_entry_times_and_validation`,
`section_deletion_clears_membership_and_preserves_threads`, and
`thread_listing_reports_persisted_section_metadata`. Baseline:
`KogwistarThreadSections` is absent and `stored_thread` hardcodes `section`,
`section_position`, and `section_entered_at` to `None`, so the selectors do
not compile.
Evidence: the full Docker gate passed 99/99 including the four new
thread-section selectors; `stored_thread` and `list_threads` now resolve
persisted section identity, and the pinned section resolves through its
synthesized identity without a seeded row.

The memory-job slice freezes three tests before implementation:
`memory_stage1_claim_respects_freshness_lease_backoff_and_retry_budget`,
`memory_stage1_success_and_no_output_update_jobs_and_outputs_atomically`, and
`memory_stage1_running_cap_and_workspace_isolation`. Baseline:
`KogwistarMemoryJobs` is absent, so the selectors do not compile.
Evidence: the full Docker gate passed 102/102 including the three new
memory-job selectors; stage-1 claims, ownership-guarded completions, retry
backoff and budget, running cap, and workspace isolation are
contract-tested.

The phase-2 consolidation slice freezes three tests before implementation:
`memory_phase2_claim_singleton_enforces_lease_backoff_and_cooldown`,
`memory_phase2_success_advances_watermark_and_rewrites_selection_flags`, and
`memory_phase2_failure_paths_floor_retries_and_recover_unowned_rows`.
Baseline: the phase-2 job surface is absent, so the selectors do not compile.
Evidence: the phase-2 job surface is implemented in `KogwistarMemoryJobs` (singleton
enqueue with a monotonic input watermark, claim ordering retry-backoff -> fresh
lease -> six-hour cooldown, ownership-guarded heartbeat, success watermark
maximum with selection-flag rewriting, retry floor, and unowned-row recovery)
and the full Docker gate passed 105/105 including the three new selectors;
`cargo clippy -p kogwistar-codex --all-targets -- -D warnings` is clean.

The startup-claims and retention-pruning slice freezes three tests before
implementation: `memory_startup_claim_scans_idle_enabled_threads_and_respects_caps`, `memory_stage1_usage_records_bump_usage_count_and_last_usage`, and `memory_retention_pruning_preserves_selected_rows_and_respects_limit`.
Baseline: the startup-claim parameter/claim-result types, the stage-1 output usage
fields, and the retention prune surface are absent, so the selectors do not compile.
Evidence: the startup-claim scan, usage recording, and retention-pruning surfaces
are implemented in `KogwistarMemoryJobs` and the full Docker gate passed 108/108
including the three new selectors; `cargo clippy -p kogwistar-codex --all-targets
-- -D warnings` is clean.

The stage-2 pipeline slice freezes four tests before implementation: `memory_phase2_input_selection_ranks_usage_recency_and_filters_disabled_and_stale`, `memory_stage1_outputs_for_global_lists_nonempty_enabled_threads_newest_first`, `memory_thread_polluted_marks_mode_and_enqueues_for_selected_baseline`, and `memory_clear_removes_stage1_outputs_and_both_job_pipelines`.
Baseline: the phase-2 input-selection, global stage-1 output listing, polluted
memory-mode marking, and memory-clear surfaces are absent, so the selectors do
not compile.
Evidence: the phase-2 input selection, global stage-1 output listing, polluted
memory-mode marking, and memory-clear surfaces are implemented in
`KogwistarMemoryJobs` and the full Docker gate passed 112/112 including the
four new selectors; `cargo clippy -p kogwistar-codex --all-targets -- -D
warnings` is clean.

The stage-2 worker orchestration slice freezes five tests before implementation:
`phase2_worker_claim_skips_leave_workspace_and_job_untouched`,
`phase2_worker_success_path_advances_watermark_and_remarks_selection`,
`phase2_worker_no_changes_with_valid_artifacts_succeeds_without_agent`,
`phase2_worker_failure_stages_mark_job_with_vendor_labels`, and
`phase2_worker_lost_ownership_keeps_lease_and_skips_baseline_reset`.
Baseline: the `Phase2Worker`, `Phase2Workspace`, `Phase2AgentRunner`,
`Phase2Heartbeat`, `Phase2AgentStatus`, `Phase2WorkerParams`, and
`Phase2RunOutcome` surfaces are absent, so the selectors fail with E0432
unresolved imports.
Evidence: the worker orchestration is implemented in `Phase2Worker::run_once`
with injected `Phase2Workspace`/`Phase2AgentRunner` traits, and the full
Docker gate passed 117/117 including the five new selectors;
`cargo clippy -p kogwistar-codex --all-targets -- -D warnings` is clean.

The stage-1 worker orchestration slice freezes four tests before implementation:
`phase1_worker_empty_startup_scan_skips_extractor`,
`phase1_worker_extracts_and_finalizes_success_with_output`,
`phase1_worker_no_output_failure_and_empty_raw_paths`, and
`phase1_worker_retry_backoff_blocks_immediate_reclaim`.
Baseline: the `Phase1Worker`, `Stage1Extractor`, `Stage1Extraction`,
`Stage1WorkerParams`, and `Stage1RunSummary` surfaces are absent, so the
selectors fail with E0432 unresolved imports.
Evidence: the stage-1 worker orchestration is implemented in
`Phase1Worker::run_once` with an injected `Stage1Extractor` trait, and the
full Docker gate passed 121/121 including the four new selectors;
`cargo clippy -p kogwistar-codex --all-targets -- -D warnings` is clean.

The startup pipeline orchestration slice freezes five tests before
implementation: `startup_pipeline_skips_when_startup_gate_closed`,
`startup_pipeline_runs_prune_guard_phase1_phase2_in_order`,
`startup_pipeline_rate_limit_denial_prunes_but_skips_phases`,
`startup_pipeline_rate_limit_error_fails_open_and_runs_phases`, and
`startup_pipeline_spawn_completes_in_background`.
Baseline: the `MemoryStartupPipeline`, `MemoryStartupParams`,
`MemoryStartupOutcome`, and `RateLimitGuard` surfaces are absent, so the
selectors fail with E0432 unresolved imports.
Evidence: the startup pipeline orchestration is implemented in
`MemoryStartupPipeline::run_once` and `spawn` with an injected `RateLimitGuard`
trait, and the full Docker gate passed 126/126 including the five new
selectors; `cargo clippy -p kogwistar-codex --all-targets -- -D warnings` is
clean.

The memory-pipeline consumers slice freezes seventeen tests before
implementation. Fifteen live in `tests/memory_consumers_contract.rs`:
`rollout_extractor_reads_fixture_and_returns_extraction`,
`rollout_extractor_v2_output_parses_summary_only`,
`rollout_extractor_malformed_rollout_returns_error`,
`rollout_extractor_success_marks_job_with_output`,
`rollout_extractor_empty_summary_routes_job_no_output`,
`consolidation_agent_fake_provider_writes_memory_and_completes`,
`consolidation_agent_completion_error_propagates`,
`consolidation_agent_ownership_lost_errors`,
`rate_limit_guard_fails_open_without_backend_auth`,
`rate_limit_guard_reached_type_denies`,
`rate_limit_guard_snapshot_below_threshold_denies`,
`rate_limit_guard_snapshot_above_threshold_allows`,
`store_rollout_source_reads_thread_record_path`,
`memory_startup_wiring_builds_pipeline_and_skips_when_gate_closed`, and
`memory_startup_wiring_gate_open_runs_real_collaborators`. Two live in
`tests/memory_git_workspace_contract.rs`:
`git_workspace_prepare_sync_diff_validate_reset_roundtrip` and
`git_workspace_artifacts_valid_probe`.
Baseline: the `MemoryCompletionClient`, `MemoryCompletionRequest`,
`RolloutSource`, `RolloutStage1Extractor`, `ConsolidationAgentRunner`,
`BackendRateLimitSource`, `BackendRateLimitGuard`, `GitRunner`,
`SystemGitRunner`, `GitMemoryWorkspace`, `StoreRolloutSource`, and
`build_memory_startup_pipeline` surfaces are absent, so the selectors fail
with E0432 unresolved imports.

The memory-provider-client slice freezes three tests before implementation:
`provider_client_streams_completion_via_local_server`,
`provider_client_maps_output_item_fallback`, and
`provider_client_maps_http_and_transport_errors`.
Baseline: `ModelModelProviderClient` is absent, so the selectors fail with
E0432 unresolved imports.

| Selector | Result |
|---|---|
| `tests/agent_graph_store_contract.rs::upsert_reparents_one_child_and_filters_status` | PASS |
| `tests/agent_graph_store_contract.rs::descendants_are_breadth_first_sorted_and_cycle_safe` | PASS |
| `tests/agent_graph_store_contract.rs::graph_records_are_workspace_isolated` | PASS |
| `tests/queue_store_contract.rs::queue_supports_mutation_pagination_reorder_and_revision_watch` | PASS |
| `tests/queue_store_contract.rs::queue_enforces_codex_capacity` | PASS |
| `tests/queue_store_contract.rs::cloned_stores_serialize_concurrent_enqueue` | PASS |
| `tests/queue_store_contract.rs::queues_are_workspace_isolated` | PASS |
| `tests/attachment_store_contract.rs::persistent_image_upload_resolves_metadata_and_bytes` | PASS |
| `tests/attachment_store_contract.rs::ephemeral_upload_stays_inline_and_missing_references_fail_closed` | PASS |
| `tests/attachment_store_contract.rs::tool_audio_preserves_declared_mime_type` | PASS |
| `tests/thread_store_contract.rs::create_append_resume_and_read_round_trip_raw_items` | PASS |
| `tests/thread_store_contract.rs::turn_and_item_projection_paginates_and_preserves_lifecycle_metadata` | PASS |
| `tests/thread_store_contract.rs::original_history_tail_after_and_range_freeze_fixed_positions` | PASS |
| `tests/thread_store_contract.rs::original_history_rejects_invalid_roots_positions_and_archived_threads` | PASS |
| `tests/thread_store_contract.rs::prepare_fork_freezes_latest_and_turn_boundaries` | PASS |
| `tests/thread_store_contract.rs::prepare_fork_rejects_invalid_sources_and_revalidates_deleted_source` | PASS |
| `tests/thread_store_contract.rs::prepare_fork_recovers_compaction_preview_and_runtime_version` | PASS |
| `tests/thread_store_contract.rs::prepare_fork_with_incomplete_compaction_keeps_full_replay` | PASS |
| `tests/thread_store_contract.rs::prepare_fork_resolves_inherited_history_and_physical_boundaries` | PASS |
| `tests/thread_store_contract.rs::prepare_fork_skips_empty_segments_and_rejects_foreign_bases` | PASS |
| `tests/thread_store_contract.rs::revert_creates_rollout_segments_and_hides_suffix_across_repeated_reverts` | PASS |
| `tests/thread_store_contract.rs::revert_preserves_multi_agent_version_and_rejects_invalid_requests` | PASS |
| `tests/goal_store_contract.rs::goal_snapshot_checkpoint_delta_matches_full_replay` | PASS |
| `tests/goal_store_contract.rs::goal_delete_deferral_and_workspace_isolation_survive_replay` | PASS |
| `tests/goal_store_contract.rs::goal_insert_update_and_expected_id_conflicts_match_codex` | PASS |
| `tests/goal_store_contract.rs::goal_accounting_modes_apply_usage_and_budget_limits` | PASS |
| `tests/read_state_contract.rs::read_state_conflicts_and_attention_dedupe_match_codex` | PASS |
| `tests/read_state_contract.rs::read_state_checkpoint_delta_recovers_without_materializing_missing_threads` | PASS |
| `tests/project_store_contract.rs::project_lifecycle_idempotency_move_and_delete_assignments` | PASS |
| `tests/project_store_contract.rs::project_list_recency_cursor_and_stale_checkpoint_replay` | PASS |
| `tests/log_store_contract.rs::log_insert_query_filters_feedback_and_max_id` | PASS |
| `tests/log_store_contract.rs::log_partition_retention_and_stale_checkpoint_replay` | PASS |
| `tests/log_store_contract.rs::log_maintenance_pruning_is_idempotent_across_partitions` | PASS |
| `tests/embedding_provider_contract.rs::openai_embedder_posts_authenticated_request_and_parses_vector` | PASS |
| `tests/embedding_provider_contract.rs::openai_embedder_rejects_http_empty_non_numeric_and_timeout_failures` | PASS |
| `tests/llm_wiki_client_contract.rs::llm_wiki_client_recalls_and_captures_through_real_mcp_transport` | PASS |
| `tests/llm_wiki_client_contract.rs::llm_wiki_client_surfaces_tool_and_transport_errors` | PASS |
| `tests/llm_wiki_client_contract.rs::llm_wiki_client_review_forwards_filters_and_returns_records` | PASS |
| `tests/llm_wiki_client_contract.rs::memory_pipeline_extracts_bounded_evidence_and_captures` | PASS |
| `tests/llm_wiki_client_contract.rs::memory_pipeline_consolidates_duplicate_evidence_records` | PASS |
| `tests/document_parser_contract.rs::parser_ingest_persists_validated_graph_and_is_idempotent` | PASS |
| `tests/document_parser_contract.rs::parser_ingest_rejects_tampered_source_spans_without_writes` | PASS |
| `tests/document_parser_contract.rs::attachment_markdown_flows_into_parser_with_atomic_lineage` | PASS |
| `tests/document_parser_contract.rs::attachment_parser_rejects_missing_and_non_markdown_without_writes` | PASS |
| `tests/document_parser_contract.rs::parser_ingest_fake_mode_stamps_parse_mode_and_is_idempotent` | PASS |
| `tests/document_parser_contract.rs::parser_ingest_provider_mode_without_provider_config_fails_closed` | PASS |
| `tests/document_parser_contract.rs::parser_ingest_unknown_mode_rejected_without_writes` | PASS |
| `tests/thread_store_contract.rs::create_persists_parent_and_fork_as_kogwistar_edges` | PASS |
| `tests/thread_store_contract.rs::cloned_stores_preserve_atomic_append_order_and_missing_threads_fail` | PASS |
| `tests/thread_store_contract.rs::unimplemented_thread_operations_fail_closed` | PASS |
| `tests/thread_store_contract.rs::metadata_patch_merges_and_clears_fields_without_noop_writes` | PASS |
| `tests/thread_store_contract.rs::archive_unarchive_enforces_visibility_and_metadata_eligibility` | PASS |
| `tests/thread_store_contract.rs::delete_tombstones_thread_items_and_lineage_edges_atomically` | PASS |
| `tests/history_memory_contract.rs::semantic_search_returns_canonical_document_and_related_edges` | PASS |
| `tests/history_memory_contract.rs::unrelated_queries_and_other_workspaces_return_no_evidence` | PASS |
| `tests/history_memory_contract.rs::mcp_lists_and_calls_the_same_semantic_history_path` | PASS |
| `tests/thread_store_contract.rs::canonical_resume_snapshot_refreshes_from_authoritative_history` | PASS |
| `tests/thread_store_contract.rs::explicit_resume_history_replaces_existing_items` | PASS |
| `tests/thread_store_contract.rs::rollout_path_latest_context_and_revision_support_recovery` | PASS |
| `tests/thread_store_contract.rs::resume_import_without_canonical_thread_fails_closed` | PASS |
| `tests/thread_store_contract.rs::list_threads_sorts_paginates_and_filters_archives` | PASS |
| `tests/thread_store_contract.rs::list_threads_applies_provider_cwd_and_search_filters` | PASS |
| `tests/thread_store_contract.rs::list_threads_honors_spawn_and_attached_relationships` | PASS |
| `tests/model_id_store_contract.rs::model_ids_assign_lookup_snapshot_and_fork_recover` | PASS |
| `tests/model_id_store_contract.rs::model_ids_are_workspace_isolated` | PASS |
| `tests/model_id_store_contract.rs::deleting_thread_tombstones_session_model_ids` | PASS |
| `tests/log_store_contract.rs::legacy_feedback_logs_parity_without_source_and_injected_source` | PASS |
| `tests/log_store_contract.rs::log_maintenance_scheduler_prunes_idempotently_and_close_stops_it` | PASS |
| `tests/state_facade_contract.rs::state_facade_serves_all_state_surfaces_across_restart` | PASS |
| `tests/llm_wiki_client_contract.rs::extraction_lease_and_idempotency_key_guard_duplicate_captures` | PASS |
| `tests/llm_wiki_client_contract.rs::consolidation_singleton_fence_rejects_concurrent_and_stale_owners` | PASS |
| `tests/llm_wiki_client_contract.rs::memory_acl_gate_blocks_capture_and_deletion_tombstones_evidence` | PASS |
| `tests/state_governance_contract.rs::guardian_feedback_retention_caps_match_codex_budgets` | PASS |
| `tests/state_governance_contract.rs::remote_control_enrollment_upsert_preserves_enabled_and_toggles` | PASS |
| `tests/thread_sections_contract.rs::thread_sections_crud_pagination_and_pinned_identities_match_codex` | PASS |
| `tests/thread_sections_contract.rs::thread_section_moves_use_gap_positions_entry_times_and_validation` | PASS |
| `tests/thread_sections_contract.rs::section_deletion_clears_membership_and_preserves_threads` | PASS |
| `tests/thread_sections_contract.rs::thread_listing_reports_persisted_section_metadata` | PASS |
| `tests/memory_jobs_contract.rs::memory_stage1_claim_respects_freshness_lease_backoff_and_retry_budget` | PASS |
| `tests/memory_jobs_contract.rs::memory_stage1_success_and_no_output_update_jobs_and_outputs_atomically` | PASS |
| `tests/memory_jobs_contract.rs::memory_stage1_running_cap_and_workspace_isolation` | PASS |
| `tests/memory_jobs_contract.rs::memory_phase2_claim_singleton_enforces_lease_backoff_and_cooldown` | PASS |
| `tests/memory_jobs_contract.rs::memory_phase2_success_advances_watermark_and_rewrites_selection_flags` | PASS |
| `tests/memory_jobs_contract.rs::memory_phase2_failure_paths_floor_retries_and_recover_unowned_rows` | PASS |
| `tests/memory_jobs_contract.rs::memory_startup_claim_scans_idle_enabled_threads_and_respects_caps` | PASS |
| `tests/memory_jobs_contract.rs::memory_stage1_usage_records_bump_usage_count_and_last_usage` | PASS |
| `tests/memory_jobs_contract.rs::memory_retention_pruning_preserves_selected_rows_and_respects_limit` | PASS |
| `tests/memory_jobs_contract.rs::memory_phase2_input_selection_ranks_usage_recency_and_filters_disabled_and_stale` | PASS |
| `tests/memory_jobs_contract.rs::memory_stage1_outputs_for_global_lists_nonempty_enabled_threads_newest_first` | PASS |
| `tests/memory_jobs_contract.rs::memory_thread_polluted_marks_mode_and_enqueues_for_selected_baseline` | PASS |
| `tests/memory_jobs_contract.rs::memory_clear_removes_stage1_outputs_and_both_job_pipelines` | PASS |
| `tests/phase2_worker_contract.rs::phase2_worker_claim_skips_leave_workspace_and_job_untouched` | PASS |
| `tests/phase2_worker_contract.rs::phase2_worker_success_path_advances_watermark_and_remarks_selection` | PASS |
| `tests/phase2_worker_contract.rs::phase2_worker_no_changes_with_valid_artifacts_succeeds_without_agent` | PASS |
| `tests/phase2_worker_contract.rs::phase2_worker_failure_stages_mark_job_with_vendor_labels` | PASS |
| `tests/phase2_worker_contract.rs::phase2_worker_lost_ownership_keeps_lease_and_skips_baseline_reset` | PASS |
| `tests/phase1_worker_contract.rs::phase1_worker_empty_startup_scan_skips_extractor` | PASS |
| `tests/phase1_worker_contract.rs::phase1_worker_extracts_and_finalizes_success_with_output` | PASS |
| `tests/phase1_worker_contract.rs::phase1_worker_no_output_failure_and_empty_raw_paths` | PASS |
| `tests/phase1_worker_contract.rs::phase1_worker_retry_backoff_blocks_immediate_reclaim` | PASS |
| `tests/memory_startup_pipeline_contract.rs::startup_pipeline_skips_when_startup_gate_closed` | PASS |
| `tests/memory_startup_pipeline_contract.rs::startup_pipeline_runs_prune_guard_phase1_phase2_in_order` | PASS |
| `tests/memory_startup_pipeline_contract.rs::startup_pipeline_rate_limit_denial_prunes_but_skips_phases` | PASS |
| `tests/memory_startup_pipeline_contract.rs::startup_pipeline_rate_limit_error_fails_open_and_runs_phases` | PASS |
| `tests/memory_startup_pipeline_contract.rs::startup_pipeline_spawn_completes_in_background` | PASS |
| `tests/memory_consumers_contract.rs::rollout_extractor_reads_fixture_and_returns_extraction` | PASS |
| `tests/memory_consumers_contract.rs::rollout_extractor_v2_output_parses_summary_only` | PASS |
| `tests/memory_consumers_contract.rs::rollout_extractor_malformed_rollout_returns_error` | PASS |
| `tests/memory_consumers_contract.rs::rollout_extractor_success_marks_job_with_output` | PASS |
| `tests/memory_consumers_contract.rs::rollout_extractor_empty_summary_routes_job_no_output` | PASS |
| `tests/memory_consumers_contract.rs::consolidation_agent_fake_provider_writes_memory_and_completes` | PASS |
| `tests/memory_consumers_contract.rs::consolidation_agent_completion_error_propagates` | PASS |
| `tests/memory_consumers_contract.rs::consolidation_agent_ownership_lost_errors` | PASS |
| `tests/memory_consumers_contract.rs::rate_limit_guard_fails_open_without_backend_auth` | PASS |
| `tests/memory_consumers_contract.rs::rate_limit_guard_reached_type_denies` | PASS |
| `tests/memory_consumers_contract.rs::rate_limit_guard_snapshot_below_threshold_denies` | PASS |
| `tests/memory_consumers_contract.rs::rate_limit_guard_snapshot_above_threshold_allows` | PASS |
| `tests/memory_consumers_contract.rs::store_rollout_source_reads_thread_record_path` | PASS |
| `tests/memory_consumers_contract.rs::memory_startup_wiring_builds_pipeline_and_skips_when_gate_closed` | PASS |
| `tests/memory_consumers_contract.rs::memory_startup_wiring_uses_injected_phase2_agent` | PASS |
| `tests/memory_consumers_contract.rs::memory_startup_wiring_default_phase2_agent_remains_lightweight` | PASS |
| `tests/memory_consumers_contract.rs::internal_consolidation_runtime_does_not_acquire_workspace_lock_before_worker_claim` | PASS |
| `tests/memory_consumers_contract.rs::memory_startup_wiring_gate_open_runs_real_collaborators` | PASS |
| `tests/memory_git_workspace_contract.rs::git_workspace_prepare_sync_diff_validate_reset_roundtrip` | PASS |
| `tests/memory_git_workspace_contract.rs::git_workspace_artifacts_valid_probe` | PASS |
| `tests/memory_provider_client_contract.rs::provider_client_streams_completion_via_local_server` | PASS |
| `tests/memory_provider_client_contract.rs::provider_client_maps_output_item_fallback` | PASS |
| `tests/memory_provider_client_contract.rs::provider_client_maps_http_and_transport_errors` | PASS |

The 78-selector frozen batch re-verified locally under Docker
(`rust:1.97.1-bookworm` on `codex-test-net`, with `KOGWISTAR_POSTGRES_DSN`
pointing at `kogwistar-postgres`): `cargo test --all-targets` passed 99/99
including lib unit tests, the parser-worker suite, and the PostgreSQL e2e,
cross-process queue, and cutover rollback suites, plus the four new
thread-section contract tests. `cargo fmt` and our-crate
`cargo clippy --all-targets` are clean.
The current 105-selector batch including the phase-2 consolidation slice, the
startup-claims/retention-pruning slice, the stage-2 pipeline slice, the
stage-2 worker orchestration slice, the stage-1 worker orchestration slice, and
the startup pipeline orchestration slice re-verified under the same gate:
126/126 passed.
The 122-selector frozen batch including the memory-pipeline consumers slice
re-verified under the same Docker gate (`rust:1.97.1-bookworm` on
`codex-test-net`, `KOGWISTAR_POSTGRES_DSN` pointing at `kogwistar-postgres`):
`cargo test --all-targets` passed 143/143 including the fifteen
memory-consumer selectors and the two git-workspace selectors, and
`cargo clippy -p kogwistar-codex --all-targets -- -D warnings` was clean
in-container and on the host. The git-workspace selectors exercised the real
`SystemGitRunner` against temp repositories inside the gate image.
GitHub Actions runs 51487421042 and 51487412823 passed both Rust jobs for
commit 0147aca on `ubuntu-latest`.
The 125-selector frozen batch including the memory-provider-client slice
re-verified under the same Docker gate (`rust:1.97.1-bookworm` on
`codex-test-net`, `KOGWISTAR_POSTGRES_DSN` pointing at `kogwistar-postgres`):
`cargo test --all-targets` passed 146/146 including the three
memory-provider-client selectors, which exercise a real local axum SSE server
(streamed completion, output-item fallback, and HTTP/transport error mapping),
and `cargo clippy -p kogwistar-codex --all-targets -- -D warnings` was clean
in-container and on the host. The binary startup pipeline now wires the
auth-bound `ModelModelProviderClient` over `create_model_provider` in place of
`UnavailableMemoryCompletion`, so claimed stage-1 jobs produce memories
through the vendor `ModelProvider` streaming path.
GitHub Actions run 51545244356 passed the Rust job for commit 208a01a on
`ubuntu-latest`.

The CODEX-08 internal consolidation thread-spawn seam freezes four provider-free
selectors before implementation:
`consolidation_agent_internal_thread_runtime_spawns_vendor_source_prompt`,
`consolidation_agent_internal_thread_runtime_ownership_lost_before_spawn_skips_thread`,
`consolidation_agent_internal_thread_runtime_error_propagates_without_writing_fallback_artifacts`,
and `phase2_worker_failure_stages_mark_job_with_vendor_labels` with its new
internal-thread spawn-error case. Baseline: the four selectors failed with
`E0432` unresolved imports for `ConsolidationThreadPrompt`,
`InternalConsolidationThreadRuntime`, `InternalThreadSpawnRequest`, and
`InternalThreadSpawnResult`. Evidence: under Docker `rust:1.97.1-bookworm` on
`codex-test-net`, the three new memory-consumer selectors passed 3/3, the
phase-2 worker selector passed 1/1, `cargo test --test memory_consumers_contract`
passed 18/18, and `cargo test --test phase2_worker_contract` passed 5/5.
`cargo fmt --check` passed on the host and
`cargo clippy -p kogwistar-codex --all-targets -- -D warnings` passed on the
host; the Docker image intentionally did not run clippy because it lacks that
component. This proves the bounded internal-thread seam and worker failure
mapping. It is not evidence that the real vendor-faithful internal Codex
consolidation E2E is complete.

The CODEX-08 concrete runtime slice adds four provider-free selectors before
implementation:
`internal_consolidation_runtime_uses_vendor_prompt_and_memory_consolidation_sources`,
`internal_consolidation_runtime_uses_vendor_prompt_builder_for_requested_root`,
`internal_consolidation_runtime_owns_cleanup_after_spawn_or_submit_failure`, and
`internal_consolidation_runtime_does_not_acquire_workspace_lock_before_worker_claim`
(renamed from the initial
`internal_consolidation_runtime_uses_one_shared_workspace_lock_owner` after the
worker-ownership review). Baseline:
the batch failed with `E0432` because
`ThreadManagerInternalConsolidationThreadRuntime` did not exist. Under Docker
`rust:1.97.1-bookworm` on `codex-test-net`, the focused batch passed 4/4 and
`cargo test --test memory_consumers_contract` passed 22/22. The concrete runtime
uses the pinned public vendor prompt builder, memory-consolidation session and
thread sources, the `memory_consolidation` turn trigger, and shutdown-before-remove
on spawn or submit failure. It rejects a request root different from its configured
root. Its original runtime-owned lock lifecycle was later removed so
`Phase2Worker` remains the sole workspace-lock owner. This was still not full
CODEX-08 E2E when the runtime slice landed because the binary had not yet selected
that path.

The CODEX-08 completion-ordering slice freezes two provider-free selectors:
`internal_consolidation_agent_runner_waits_for_thread_completion` and
`internal_consolidation_agent_runner_spawn_error_propagates`. The first gates
the new runtime terminal-wait seam and fails if `Completed` is returned after
spawn alone; the second checks that a runtime spawn error propagates. Under
Docker `rust:1.97.1-bookworm` on `codex-test-net`, the focused batch passed
2/2, `cargo test --test memory_consumers_contract` passed 24/24, and
`cargo test --test phase2_worker_contract` passed 5/5. Host
`cargo fmt --check` passed. The Docker image lacks Clippy, so the independent
host Clippy gate is run separately before commit.
The repository-wide Docker `cargo test --all-targets` attempt did not reach the
test phase because `ld` terminated with a bus error while linking an unrelated
test binary; its rerun then reported no space on the Docker filesystem. The
changed memory-consumer and phase-2 contracts remain the verified gates for
this slice.

The CODEX-08 concrete binary-selection slice freezes three provider-free
selectors before implementation:
`memory_startup_wiring_uses_injected_phase2_agent`,
`memory_startup_wiring_default_phase2_agent_remains_lightweight`, and
`internal_consolidation_runtime_does_not_acquire_workspace_lock_before_worker_claim`.
The first two failed RED with `E0061` because
`build_memory_startup_pipeline` did not accept a phase-2 runner; the lock selector
failed until the runtime stopped acquiring the workspace lock before the phase-2
worker claimed it. After the focused test correction required the injected agent
to write valid memory artifacts, the frozen batch passed 3/3.
`cargo test --test memory_consumers_contract` then passed 26/26 and
`cargo test --test phase2_worker_contract` passed 5/5 under Docker
`rust:1.97.1-bookworm` on `codex-test-net`. The binary constructs
`ThreadManager` before starting memory consolidation and injects
`InternalConsolidationAgentRunner` with
`ThreadManagerInternalConsolidationThreadRuntime`; `None` retains the lightweight
runner for existing library and provider-free callers. The runtime no longer owns
a second workspace-lock lifecycle: `Phase2Worker` remains the authority for
prepare/sync/validate/reset locking and cleanup. `cargo fmt --check` and
`cargo clippy --all-targets -- -D warnings` passed in Docker. This does not yet
prove a real provider-backed internal Codex consolidation turn end to end.

The CODEX-08 consolidation-config slice freezes one provider-free selector:
`internal_consolidation_config_is_ephemeral_workspace_write_and_recursion_disabled`.
The selector was frozen before implementation, when
`build_internal_consolidation_config` did not exist. Under Docker
`rust:1.97.1-bookworm` on `codex-test-net`, the focused selector passed 1/1 and
`cargo test --test memory_consumers_contract` passed 27/27. The binary now
constructs the internal consolidation config with the vendor
`MemoriesConfig.consolidation_service_tier` string (not Option), wires it into
`ThreadManagerInternalConsolidationThreadRuntime`, and the test validates that
the config is ephemeral, workspace-write, and recursion-disabled.
`cargo fmt --check` passed on the host. This does not yet prove a real
provider-backed internal Codex consolidation turn end to end; the E2E remains
OPEN.

The CODEX-08 provider-backed E2E slice freezes six observable assertions in
`scripts/test-kogwistar-codex-core.ps1` before implementation:

1. `startup_gate_open`: the isolated binary reports the memory pipeline gate
   open and constructs the concrete internal-thread runner.
2. `durable_rollout_claimed`: an old eligible rollout is discovered and claimed
   from durable Kogwistar history.
3. `internal_thread_started`: the real runtime starts a thread with
   `SessionSource::Internal(MemoryConsolidation)`,
   `ThreadSource::MemoryConsolidation`, and the `memory_consolidation` trigger.
4. `memory_artifacts_valid`: the agent produces non-empty `MEMORY.md` and a
   `memory_summary.md` whose first line is exactly `v1`.
5. `internal_thread_terminated`: the worker observes the spawned thread reach
   its terminal lifecycle state.
6. `internal_history_durable`: a fresh Kogwistar-backed reader observes the
   internal thread with persisted history.

Baseline before the implementation slice: 0/6, 6 unrun. The existing binary
reported only the final root-thread `kogwistar.history` summary and tracing
warnings, so it exposed neither the internal thread identity nor the concrete
startup-pipeline result. The live runner therefore cannot currently distinguish
a completed phase-2 thread from a skipped or lightweight fallback.

Validation: `cargo test --all-targets` passed 74/74 frozen selectors on Linux
with Rust 1.100.1. `cargo fmt --check` and
`cargo clippy --all-targets -- -D warnings` also passed. The 74-test batch
was re-verified locally under Docker (`rust:1.97.1-bookworm` on
`codex-test-net`, with `KOGWISTAR_POSTGRES_DSN` pointing at
`kogwistar-postgres`): all targets passed 95/95 including lib unit tests,
the parser-worker suite, and the PostgreSQL e2e, cross-process queue, and
cutover rollback suites passed 5/5, 4/4, and 3/3. GitHub Actions run
49180546426 passed all three steps on
`ubuntu-latest` for the original 10-test batch; run 49232862438 passed all
three steps for the preceding 14-test batch; run 49316973767 passed all three
steps for the 20-test semantic-memory batch; run 49434764161 passed all three
steps for the 20-test batch including the custom Codex binary; run 49475551303
passed all three steps for the 24-test batch; run 49492284151 passed all three
steps for the 27-test batch; runs 49518682390 and 49521044475 passed all three
steps for the 30-test batch; run 49663091294 passed all three steps for the
31-test batch; run 49757560794 passed all three steps for the 33-test batch;
run 49915303603 passed all three steps for the 35-test batch; run 50016589554
passed all three steps for the 37-test batch; run 50043710827 passed all three
steps for the 39-test batch; run 50077024710 passed all three steps for the
41-test batch; run 50098693182 passed all three steps for the current 43-test
43-test batch; run 50151857309 passed all three steps for the current 45-test
45-test batch; run 50189006812 passed all three steps for the current 47-test
47-test batch; run 50208282279 passed all three steps for the current 49-test
49-test batch; run 50230133028 passed all three steps for the current 51-test
51-test batch; run 50237209002 passed all three steps for the current 52-test
52-test batch; run 50250050807 passed all three steps for the current 54-test
54-test batch; run 50279439263 passed all three steps for the current 56-test
56-test batch; run 50293087094 passed all three steps for the current 58-test
58-test batch; run 50312433907 passed all three steps for the current 59-test
59-test batch; run 50340608024 passed all main-crate and worker checks for the
current 61-test
batch.
The current 63-test attachment batch passed 63/63 on Linux with Rust
1.100.1 via `cargo test --all-targets` with both `cargo fmt --check` gates.
GitHub Actions run 50549710078 passed all steps on `ubuntu-latest` for the
same 63-test attachment batch.
The current 72-test state-runtime/memory-governance batch passed 72/72
locally under Docker with `cargo clippy --all-targets -- -D warnings`;
GitHub Actions run 51004691450 passed all steps on `ubuntu-latest` for the
same 72-test batch.
GitHub Actions run 51047292550 passed all steps on `ubuntu-latest` for the
74-test batch including the guardian-feedback and remote-control slices.
GitHub Actions run 51059981259 passed all steps on `ubuntu-latest` for the
current 78-test batch including the thread-section slice.

## Integration Items

| ID | Item | State |
|---|---|---|
| CODEX-01 | Import real Codex traits and pinned Kogwistar store dependencies | PASS |
| CODEX-02 | Implement `AgentGraphStore` using canonical Kogwistar graph mutations | PASS: in-memory backend |
| CODEX-03 | Implement pending-input `QueueStore`, including revision watch and atomic reorder | PASS: shared-clone operation lock only |
| CODEX-04 | Implement persistent and ephemeral `AttachmentStore` behavior | PASS: in-memory backend |
| CODEX-05 | Reproduce vendoring and run the frozen batch in GitHub Actions | PASS: run 49180546426 |
| CODEX-06 | Implement Codex `ThreadStore` with canonical Kogwistar nodes, edges, and events | PASS: in-memory backend; legacy and paginated history, lifecycle, resume and model context, discovery, model IDs, projections, original-history reads, inherited forks, and replacement-rollout reverts verified. PostgreSQL and cross-process authority remain under CODEX-10 |
| CODEX-07 | Adapt Codex `StateRuntime` calls to Kogwistar state and projection APIs | IN PROGRESS: goal CRUD/accounting/deferral, read-state, project registry, log filters/feedback/retention, idempotent maintenance, legacy feedback-log reads through an injected source, owned maintenance scheduler, the `KogwistarStateFacade` call boundary with restart recovery, guardian review-feedback retention caps, remote-control enrollment CRUD, thread-section CRUD/listing/gap-ordered membership, the stage-1 memory extraction job lifecycle (ownership-token claims, freshness skips, retry backoff/budget, running cap), the phase-2 global consolidation job lifecycle (singleton enqueue watermark, claim ordering with retry/lease/cooldown skips, heartbeat, success watermark plus selection-flag rewrite, retry floor, unowned recovery), startup stage-1 claims (idle/enabled/source-filtered scans with caps), stage-1 output usage recording, retention pruning, the stage-2 pipeline data surfaces (phase-2 input selection ranking, global stage-1 output listing, polluted memory-mode marking with baseline re-consolidation enqueue, and memory clear), and the stage-2 consolidation worker orchestration (claim, workspace prepare/sync/diff/validate/reset stages, agent spawn with heartbeat, artifact validation, ownership confirmation before baseline reset, vendor failure labels, and ownership-lost lease retention) PASS through injected workspace and agent traits, and the stage-1 worker orchestration (startup-scan claims, per-claim extraction, success/no-output/failure finalization, empty-raw no-output rule, dynamic failure reason, and retry-backoff reclaim blocking) PASS through an injected `Stage1Extractor` trait, and the startup memory pipeline orchestration (startup-gate skip, prune-before-quota ordering, fail-open rate-limit guard, one phase-1 extraction batch then one phase-2 consolidation attempt, and a spawn entry point) PASS through an injected `RateLimitGuard` trait; the facade-level StateRuntime call boundary is BLOCKED-upstream (concrete `StateRuntime`/`MemoryStore` with no injection seam, mirroring the CODEX-12 blocker class), and the real in-process consumers PASS per `doc/adr_memory_pipeline_consumers.md`: the rollout stage-1 extractor, the lightweight consolidation agent, the git-baseline workspace, the backend rate-limit guard, and the binary startup wiring through the `MemoryCompletionClient`, `RolloutSource`, `BackendRateLimitSource`, and `GitRunner` seams; the auth-bound model provider client PASSes - the three memory-provider-client selectors passed under the Docker gate and the binary startup pipeline wires ``ModelModelProviderClient`` over ``create_model_provider`` in place of ``UnavailableMemoryCompletion`` - and the vendor-faithful thread-spawning agent remains OPEN for the CODEX-08 E2E milestone; see `doc/state_runtime_seam.md` |
| CODEX-08 | Integrate semantic Codex history retrieval and LLM-Wiki memory through external APIs | IN PROGRESS: vector indexing, canonical evidence plus edges, MCP round-trip, live Codex lexical-vector, OpenAI-compatible provider HTTP/timeout/validation, LLM-Wiki MCP recall/review/capture, bounded evidence extraction, review-backed consolidation, extraction leases with idempotency keys, consolidation singleton fencing, ACL capture gates, deletion tombstone/retraction, the auth-bound memory completion client wired into the binary startup pipeline, the binary-style durable history summary/recovery contract, the concrete `ThreadManager` internal-consolidation runtime, its concrete binary selection, and the consolidation-config slice PASS; the runtime's four provider-free selectors pass 4/4, completion ordering passes 2/2, binary selection passes 3/3, the config slice passes 1/1, and the full memory-consumer contract passes 27/27 under Docker. The real provider-backed internal Codex thread-spawning consolidation E2E remains OPEN |
| CODEX-09 | Integrate kg-doc-parser, Kogwistar Agent governance, and optional Agent Suite orchestration through their external APIs | PASS: pinned Rust worker, page-index Markdown validation, atomic graph ingestion, idempotent re-ingestion, and attachment-to-parser Markdown lineage PASS on in-memory backend; OCR/layerwise/provider ingestion remain OPEN; Agent governance PASS on in-memory backend; Agent Suite is optional orchestration only |
| CODEX-10 | Wire and verify PostgreSQL-backed adapters, cross-process queues, and cutover rollback | COMPLETE: PostgreSQL adapters are wired through one `KogwistarBackend`; e2e PostgreSQL 5/5, cross-process queue 4/4, and cutover rollback 3/3 passed under Docker against `pgvector/pgvector:pg15`. `cargo test --all-targets` and clippy `--all-targets -D warnings` also passed; GitHub Actions run 50852838634 passed the same gates on `ubuntu-latest`. |
| CODEX-11 | Build Codex with Kogwistar adapters selected and run end-to-end replacement tests | COMPLETE: the pinned-vendor Linux debug binary wires ThreadStore, AttachmentStore, and AgentGraphStore into `ThreadManager`; a real turn against `pgvector/pgvector:pg15` completed with 16 history items at revision 14, and PostgreSQL contains 17 `codex.thread_item` nodes through ordinal 15 plus 31 `entity_events`. The binary now initializes the graph schema exactly as the contract-test factory does. Native Windows linking remains the separate CODEX-12 blocker. |
| CODEX-12 | Compile the adapter crate on Windows | BLOCKED: upstream Codex PTY defect, see `doc/upstream_codex_windows_build_issue.md` |

The frozen batch is 126 selectors: 126 passing. No full ADR phase is marked complete, and local in-memory success is evidence of provider-mode dispatch, fake-mode determinism, and reject-path coverage.
In-memory success is not evidence of distributed or PostgreSQL authority.
Kogwistar Core and LLM-Wiki implementation or migration tasks are tracked in
their own repositories.





