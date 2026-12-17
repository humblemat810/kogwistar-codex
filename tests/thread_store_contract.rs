mod common;

use std::sync::Arc;

use chrono::{Duration, TimeZone};
use codex_protocol::config_types::ModeKind;
use codex_protocol::items::{TurnItem, UserMessageItem};
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::{
    ItemCompletedEvent, ItemStartedEvent, MultiAgentVersion, ThreadHistoryMode, TurnAbortReason,
    TurnAbortedEvent, TurnCompleteEvent, TurnStartedEvent,
};
use codex_rollout::{CompactedItem, CompactionResumeMetadata, ResponseItemEnvelope, RolloutItem};
use codex_thread_store::{
    AppendThreadItemsParams, ArchiveThreadParams, CreateThreadParams, DeleteThreadParams,
    ForkBoundary, LoadThreadHistoryParams, OriginalHistoryRequest, PrepareForkParams,
    ReadThreadByRolloutPathParams, ReadThreadParams, ResumeThreadParams, RevertThreadParams,
    ThreadMetadataPatch, ThreadStore, ThreadStoreError, UpdateThreadMetadataParams,
};
use kogwistar_codex::KogwistarThreadStore;
use kogwistar_store::{GraphMutationStore, GraphProjectionRead, GraphScope, MetadataFilter};

use common::{backend, create_thread_params, thread_id};

fn started_turn(_thread_id: codex_protocol::ThreadId, turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg {
        event: codex_protocol::protocol::EventMsg::TurnStarted(TurnStartedEvent {
            turn_attribution: None,
            turn_id: turn_id.to_owned(),
            client_turn_id: None,
            root_turn_id: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: ModeKind::Default,
        }),
        metadata: None,
    }
}

fn completed_turn(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg {
        event: codex_protocol::protocol::EventMsg::TurnComplete(TurnCompleteEvent {
            root_turn_id: None,
            turn_id: turn_id.to_owned(),
            client_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(12),
            duration_ms: Some(2_000),
            time_to_first_token_ms: None,
        }),
        metadata: None,
    }
}

fn completed_user_message(
    thread_id: codex_protocol::ThreadId,
    item_id: &str,
    text: &str,
) -> RolloutItem {
    RolloutItem::EventMsg {
        event: codex_protocol::protocol::EventMsg::ItemCompleted(ItemCompletedEvent {
            thread_id,
            turn_id: "turn-one".to_owned(),
            item: TurnItem::UserMessage(UserMessageItem {
                id: item_id.to_owned(),
                client_id: None,
                content: vec![codex_protocol::user_input::UserInput::Text {
                    text: text.to_owned(),
                    text_elements: Vec::new(),
                }],
            }),
            content_token_count: None,
            started_at_ms: Some(11_000),
            completed_at_ms: 12_000,
        }),
        metadata: None,
    }
}

fn compaction(
    replacement_history: Option<Vec<ResponseItemEnvelope>>,
    multi_agent_version: Option<MultiAgentVersion>,
) -> RolloutItem {
    let resume_metadata = multi_agent_version.map(|version| CompactionResumeMetadata {
        next_item_ordinal: None,
        rejected_audio_file_ids: Default::default(),
        spawn_environment_grant: None,
        dynamic_tools: None,
        observation_clock_floor_ms: None,
        multi_agent_version: Some(version),
        last_started_turn_id: None,
        turn_attribution: None,
        previous_turn_settings: None,
    });
    RolloutItem::Compacted(Box::new(CompactedItem {
        message: "compacted".to_owned(),
        replacement_history,
        guardian_history: None,
        retained_context: None,
        mcp_resource_origins: None,
        window_number: Some(1),
        first_window_id: None,
        previous_window_id: None,
        window_id: None,
        compaction_response_id: None,
        latest_token_usage_record: None,
        resume_metadata,
    }))
}

fn forked_thread_params(
    thread_id: codex_protocol::ThreadId,
    source_thread_id: codex_protocol::ThreadId,
    history_base: Option<codex_protocol::protocol::HistoryPosition>,
) -> CreateThreadParams {
    let mut params = create_thread_params(thread_id);
    params.history_mode = ThreadHistoryMode::Paginated;
    params.forked_from_id = Some(source_thread_id);
    params.history_base = history_base;
    params
}

#[tokio::test]
async fn create_append_resume_and_read_round_trip_raw_items() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(100);
    let created = create_thread_params(thread);
    store.create_thread(created.clone()).await.unwrap();

    let dynamic = RolloutItem::DynamicToolsUpdated {
        thread_id: thread,
        tools: Vec::new(),
    };
    let filtered = RolloutItem::ResponseItem(ResponseItemEnvelope {
        item: ResponseItem::Other,
        metadata: None,
    });
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![dynamic.clone(), filtered],
        })
        .await
        .unwrap();

    let history = store
        .load_history(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap();
    assert_eq!(history.items.len(), 2);
    assert!(matches!(history.items[0], RolloutItem::SessionMeta(_)));
    assert_eq!(
        serde_json::to_value(&history.items[1]).unwrap(),
        serde_json::to_value(dynamic).unwrap()
    );
    assert_eq!(history.revision.as_deref(), Some("1"));

    let resumed = store
        .resume_thread(ResumeThreadParams {
            thread_id: thread,
            rollout_path: None,
            history: None,
            history_revision: None,
            include_archived: false,
            metadata: created.metadata.clone(),
        })
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(resumed.as_slice()).unwrap(),
        serde_json::to_value(&history.items).unwrap()
    );

    let read = store
        .read_thread(ReadThreadParams {
            thread_id: thread,
            include_archived: false,
            include_history: true,
        })
        .await
        .unwrap();
    assert_eq!(read.model_provider, "kogwistar-test-provider");
    assert_eq!(read.cwd, created.metadata.cwd.unwrap());
    assert_eq!(read.history.unwrap().items.len(), 2);
}

#[tokio::test]
async fn turn_and_item_projection_paginates_and_preserves_lifecycle_metadata() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(600);
    let mut created = create_thread_params(thread);
    created.history_mode = ThreadHistoryMode::Paginated;
    store.create_thread(created).await.unwrap();
    let turn_one = "turn-one".to_owned();
    let turn_two = "turn-two".to_owned();
    let first_message = TurnItem::UserMessage(UserMessageItem {
        id: "message-one".to_owned(),
        client_id: None,
        content: vec![codex_protocol::user_input::UserInput::Text {
            text: "first".to_owned(),
            text_elements: Vec::new(),
        }],
    });
    let second_message = TurnItem::UserMessage(UserMessageItem {
        id: "message-two".to_owned(),
        client_id: None,
        content: vec![codex_protocol::user_input::UserInput::Text {
            text: "second".to_owned(),
            text_elements: Vec::new(),
        }],
    });
    let events = vec![
        RolloutItem::EventMsg {
            event: codex_protocol::protocol::EventMsg::TurnStarted(TurnStartedEvent {
                turn_attribution: None,
                turn_id: turn_one.clone(),
                client_turn_id: None,
                root_turn_id: None,
                trace_id: None,
                started_at: Some(10),
                model_context_window: None,
                collaboration_mode_kind: ModeKind::Default,
            }),
            metadata: None,
        },
        RolloutItem::EventMsg {
            event: codex_protocol::protocol::EventMsg::ItemStarted(ItemStartedEvent {
                thread_id: thread,
                turn_id: turn_one.clone(),
                item: first_message.clone(),
                started_at_ms: 11_000,
            }),
            metadata: None,
        },
        RolloutItem::EventMsg {
            event: codex_protocol::protocol::EventMsg::ItemCompleted(ItemCompletedEvent {
                thread_id: thread,
                turn_id: turn_one.clone(),
                item: first_message,
                content_token_count: None,
                started_at_ms: Some(11_000),
                completed_at_ms: 12_000,
            }),
            metadata: None,
        },
        RolloutItem::EventMsg {
            event: codex_protocol::protocol::EventMsg::TurnComplete(TurnCompleteEvent {
                root_turn_id: None,
                turn_id: turn_one.clone(),
                client_turn_id: None,
                last_agent_message: None,
                error: None,
                started_at: Some(10),
                completed_at: Some(12),
                duration_ms: Some(2_000),
                time_to_first_token_ms: None,
            }),
            metadata: None,
        },
        RolloutItem::EventMsg {
            event: codex_protocol::protocol::EventMsg::TurnStarted(TurnStartedEvent {
                turn_attribution: None,
                turn_id: turn_two.clone(),
                client_turn_id: None,
                root_turn_id: None,
                trace_id: None,
                started_at: Some(20),
                model_context_window: None,
                collaboration_mode_kind: ModeKind::Default,
            }),
            metadata: None,
        },
        RolloutItem::EventMsg {
            event: codex_protocol::protocol::EventMsg::ItemCompleted(ItemCompletedEvent {
                thread_id: thread,
                turn_id: turn_two.clone(),
                item: second_message,
                content_token_count: None,
                started_at_ms: Some(21_000),
                completed_at_ms: 22_000,
            }),
            metadata: None,
        },
        RolloutItem::EventMsg {
            event: codex_protocol::protocol::EventMsg::TurnAborted(TurnAbortedEvent {
                root_turn_id: None,
                turn_id: Some(turn_two.clone()),
                client_turn_id: None,
                reason: TurnAbortReason::Interrupted,
                error: None,
                started_at: Some(20),
                completed_at: Some(22),
                duration_ms: Some(2_000),
            }),
            metadata: None,
        },
    ];
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: events,
        })
        .await
        .unwrap();

    let turns = store
        .list_turns(codex_thread_store::ListTurnsParams {
            thread_id: thread,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: codex_thread_store::SortDirection::Asc,
            items_view: codex_thread_store::StoredTurnItemsView::Summary,
        })
        .await
        .unwrap();
    assert_eq!(turns.turns.len(), 2);
    assert_eq!(
        turns.turns[0].status,
        codex_thread_store::StoredTurnStatus::Completed
    );
    assert_eq!(
        turns.turns[1].status,
        codex_thread_store::StoredTurnStatus::Interrupted
    );
    assert_eq!(turns.turns[0].items.len(), 1);
    assert_eq!(turns.turns[0].items[0].item_id, "message-one");
    assert_eq!(turns.turns[0].items[0].completed_at_ms, Some(12_000));
    assert!(turns.items_revision.is_some());

    let mut item_params = codex_thread_store::ListItemsParams {
        item_ids: None,
        thread_id: thread,
        turn_id: None,
        include_archived: false,
        position: None,
        page_size: 1,
        sort_direction: codex_thread_store::SortDirection::Asc,
        sort_key: codex_thread_store::ItemSortKey::CreatedAtOrdinal,
        after_updated_at_ordinal: None,
        before_updated_at_ordinal: None,
    };
    let first_items = store.list_items(item_params.clone()).await.unwrap();
    assert_eq!(first_items.items.len(), 1);
    assert_eq!(first_items.items[0].item_id, "message-one");
    assert!(first_items.next_cursor.is_some());
    item_params.position = Some(codex_thread_store::ListItemsPosition::Cursor(
        first_items.next_cursor.unwrap(),
    ));
    let second_items = store.list_items(item_params).await.unwrap();
    assert_eq!(second_items.items.len(), 1);
    assert_eq!(second_items.items[0].item_id, "message-two");
    assert!(String::from_utf8_lossy(&second_items.items[0].item_json).contains("message-two"));

    let head = store.read_history_head(thread).await.unwrap();
    assert_eq!(
        head.turns_backwards_cursor.as_deref(),
        Some(turn_two.as_str())
    );
    assert_eq!(head.items_backwards_cursor.as_deref(), Some("message-two"));
    assert!(head.items_revision.is_some());
}

#[tokio::test]
async fn original_history_tail_after_and_range_freeze_fixed_positions() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(610);
    let mut created = create_thread_params(thread);
    created.history_mode = ThreadHistoryMode::Paginated;
    store.create_thread(created).await.unwrap();
    let turn_item = |turn_id: &str| RolloutItem::EventMsg {
        event: codex_protocol::protocol::EventMsg::TurnStarted(TurnStartedEvent {
            turn_attribution: None,
            turn_id: turn_id.to_owned(),
            client_turn_id: None,
            root_turn_id: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: ModeKind::Default,
        }),
        metadata: None,
    };

    let start = store
        .read_original_history(thread, OriginalHistoryRequest::Tail)
        .await
        .unwrap()
        .end;
    assert_eq!(start.thread_id, thread);
    assert_eq!(start.end_ordinal_exclusive, 1);
    assert!(start.end_byte_offset > 0);

    let first = turn_item("turn-one");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![first.clone()],
        })
        .await
        .unwrap();
    let after = store
        .read_original_history(thread, OriginalHistoryRequest::After(start))
        .await
        .unwrap();
    assert_eq!(after.items.len(), 1);
    assert_eq!(after.items[0].end, after.end);
    assert_eq!(after.end.end_ordinal_exclusive, 2);
    assert!(after.end.end_byte_offset > start.end_byte_offset);
    assert_eq!(
        serde_json::to_value(&after.items[0].item).unwrap(),
        serde_json::to_value(&first).unwrap()
    );

    let cutoff = after.end;
    let second = turn_item("turn-two");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![second.clone()],
        })
        .await
        .unwrap();
    let bounded = store
        .read_original_history(thread, OriginalHistoryRequest::Range { start, end: cutoff })
        .await
        .unwrap();
    assert_eq!(bounded.end, cutoff);
    assert_eq!(bounded.items.len(), 1);
    assert_eq!(
        serde_json::to_value(&bounded.items[0].item).unwrap(),
        serde_json::to_value(&first).unwrap()
    );

    let suffix = store
        .read_original_history(thread, OriginalHistoryRequest::After(cutoff))
        .await
        .unwrap();
    assert_eq!(suffix.items.len(), 1);
    assert_eq!(suffix.items[0].end, suffix.end);
    assert_eq!(
        serde_json::to_value(&suffix.items[0].item).unwrap(),
        serde_json::to_value(&second).unwrap()
    );
    let tail = store
        .read_original_history(thread, OriginalHistoryRequest::Tail)
        .await
        .unwrap();
    assert!(tail.items.is_empty());
    assert_eq!(tail.end, suffix.end);
}

#[tokio::test]
async fn original_history_rejects_invalid_roots_positions_and_archived_threads() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let legacy = thread_id(611);
    store
        .create_thread(create_thread_params(legacy))
        .await
        .unwrap();
    assert!(matches!(
        store
            .read_original_history(legacy, OriginalHistoryRequest::Tail)
            .await
            .err()
            .unwrap(),
        ThreadStoreError::Unsupported { .. }
    ));

    let forked = thread_id(612);
    let mut forked_params = create_thread_params(forked);
    forked_params.history_mode = ThreadHistoryMode::Paginated;
    forked_params.forked_from_id = Some(thread_id(613));
    store.create_thread(forked_params).await.unwrap();
    assert!(matches!(
        store
            .read_original_history(forked, OriginalHistoryRequest::Tail)
            .await
            .err()
            .unwrap(),
        ThreadStoreError::Unsupported { .. }
    ));

    let thread = thread_id(614);
    let mut created = create_thread_params(thread);
    created.history_mode = ThreadHistoryMode::Paginated;
    store.create_thread(created).await.unwrap();
    let start = store
        .read_original_history(thread, OriginalHistoryRequest::Tail)
        .await
        .unwrap()
        .end;
    let wrong_thread = codex_protocol::protocol::HistoryPosition {
        thread_id: thread_id(615),
        ..start
    };
    let wrong_ordinal = codex_protocol::protocol::HistoryPosition {
        end_ordinal_exclusive: start.end_ordinal_exclusive + 1,
        ..start
    };
    let wrong_offset = codex_protocol::protocol::HistoryPosition {
        end_byte_offset: start.end_byte_offset + 1,
        ..start
    };
    for position in [wrong_thread, wrong_ordinal, wrong_offset] {
        assert!(matches!(
            store
                .read_original_history(thread, OriginalHistoryRequest::After(position))
                .await
                .err()
                .unwrap(),
            ThreadStoreError::InvalidRequest { .. }
        ));
    }
    assert!(matches!(
        store
            .read_original_history(
                thread,
                OriginalHistoryRequest::Range {
                    start,
                    end: codex_protocol::protocol::HistoryPosition {
                        end_ordinal_exclusive: 0,
                        end_byte_offset: 0,
                        ..start
                    },
                },
            )
            .await
            .err()
            .unwrap(),
        ThreadStoreError::InvalidRequest { .. }
    ));
    assert!(matches!(
        store
            .read_original_history(thread_id(616), OriginalHistoryRequest::Tail)
            .await
            .err()
            .unwrap(),
        ThreadStoreError::ThreadNotFound { .. }
    ));

    store
        .archive_thread(ArchiveThreadParams { thread_id: thread })
        .await
        .unwrap();
    assert!(matches!(
        store
            .read_original_history(thread, OriginalHistoryRequest::Tail)
            .await
            .err()
            .unwrap(),
        ThreadStoreError::ThreadNotFound { .. }
    ));
}

#[tokio::test]
async fn prepare_fork_freezes_latest_and_turn_boundaries() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let source = thread_id(620);
    let mut created = create_thread_params(source);
    created.history_mode = ThreadHistoryMode::Paginated;
    store.create_thread(created).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source,
            items: vec![
                started_turn(source, "turn-one"),
                completed_turn("turn-one"),
                started_turn(source, "turn-two"),
                completed_turn("turn-two"),
            ],
        })
        .await
        .unwrap();

    let latest = store
        .prepare_fork(PrepareForkParams {
            thread_id: source,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    assert_eq!(latest.source_thread_id, source);
    assert_eq!(latest.model_context.len(), 5);
    let latest_base = latest.history_base.unwrap();
    assert_eq!(latest_base.end_ordinal_exclusive, 5);

    for boundary in [
        ForkBoundary::ThroughTurn("turn-one".to_owned()),
        ForkBoundary::BeforeTurn("turn-two".to_owned()),
    ] {
        let prepared = store
            .prepare_fork(PrepareForkParams {
                thread_id: source,
                boundary,
            })
            .await
            .unwrap();
        assert_eq!(prepared.history_base.unwrap().end_ordinal_exclusive, 3);
        assert_eq!(prepared.model_context.len(), 3);
    }
    let before_first = store
        .prepare_fork(PrepareForkParams {
            thread_id: source,
            boundary: ForkBoundary::BeforeTurn("turn-one".to_owned()),
        })
        .await
        .unwrap();
    assert!(before_first.history_base.is_none());
    assert_eq!(before_first.model_context.len(), 1);
    assert!(matches!(
        before_first.model_context.first(),
        Some(RolloutItem::SessionMeta(_))
    ));

    store
        .append_items(AppendThreadItemsParams {
            thread_id: source,
            items: vec![started_turn(source, "turn-three")],
        })
        .await
        .unwrap();
    assert_eq!(latest.model_context.len(), 5);
    assert_eq!(latest_base.end_ordinal_exclusive, 5);
    let current_end = store
        .read_original_history(source, OriginalHistoryRequest::Tail)
        .await
        .unwrap()
        .end;
    assert_eq!(current_end.end_ordinal_exclusive, 6);

    let child = thread_id(621);
    let mut child_params = create_thread_params(child);
    child_params.history_mode = ThreadHistoryMode::Paginated;
    child_params.forked_from_id = Some(source);
    child_params.history_base = latest.history_base;
    store.create_thread(child_params).await.unwrap();

    let stale_child = thread_id(622);
    let mut stale_params = create_thread_params(stale_child);
    stale_params.history_mode = ThreadHistoryMode::Paginated;
    stale_params.forked_from_id = Some(source);
    stale_params.history_base = Some(codex_protocol::protocol::HistoryPosition {
        end_byte_offset: latest_base.end_byte_offset + 1,
        ..latest_base
    });
    assert!(matches!(
        store.create_thread(stale_params).await.err().unwrap(),
        ThreadStoreError::InvalidRequest { .. }
    ));
}

#[tokio::test]
async fn prepare_fork_rejects_invalid_sources_and_revalidates_deleted_source() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let legacy = thread_id(623);
    store
        .create_thread(create_thread_params(legacy))
        .await
        .unwrap();
    assert!(matches!(
        store
            .prepare_fork(PrepareForkParams {
                thread_id: legacy,
                boundary: ForkBoundary::Latest,
            })
            .await
            .err()
            .unwrap(),
        ThreadStoreError::Unsupported { .. }
    ));

    let source = thread_id(624);
    let mut created = create_thread_params(source);
    created.history_mode = ThreadHistoryMode::Paginated;
    store.create_thread(created).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source,
            items: vec![started_turn(source, "open-turn")],
        })
        .await
        .unwrap();
    for boundary in [
        ForkBoundary::ThroughTurn("open-turn".to_owned()),
        ForkBoundary::ThroughTurn("missing".to_owned()),
        ForkBoundary::BeforeTurn("missing".to_owned()),
    ] {
        assert!(matches!(
            store
                .prepare_fork(PrepareForkParams {
                    thread_id: source,
                    boundary,
                })
                .await
                .err()
                .unwrap(),
            ThreadStoreError::InvalidRequest { .. }
        ));
    }
    let before_open = store
        .prepare_fork(PrepareForkParams {
            thread_id: source,
            boundary: ForkBoundary::BeforeTurn("open-turn".to_owned()),
        })
        .await
        .unwrap();
    assert!(before_open.history_base.is_none());

    let prepared = store
        .prepare_fork(PrepareForkParams {
            thread_id: source,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    store
        .delete_thread(DeleteThreadParams { thread_id: source })
        .await
        .unwrap();
    let child = thread_id(625);
    let mut child_params = create_thread_params(child);
    child_params.history_mode = ThreadHistoryMode::Paginated;
    child_params.forked_from_id = Some(source);
    child_params.history_base = prepared.history_base;
    assert!(matches!(
        store.create_thread(child_params).await.err().unwrap(),
        ThreadStoreError::ThreadNotFound { .. }
    ));

    let archived = thread_id(626);
    let mut archived_params = create_thread_params(archived);
    archived_params.history_mode = ThreadHistoryMode::Paginated;
    store.create_thread(archived_params).await.unwrap();
    store
        .archive_thread(ArchiveThreadParams {
            thread_id: archived,
        })
        .await
        .unwrap();
    assert!(matches!(
        store
            .prepare_fork(PrepareForkParams {
                thread_id: archived,
                boundary: ForkBoundary::Latest,
            })
            .await
            .err()
            .unwrap(),
        ThreadStoreError::ThreadNotFound { .. }
    ));
}

#[tokio::test]
async fn prepare_fork_recovers_compaction_preview_and_runtime_version() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let source = thread_id(630);
    let mut created = create_thread_params(source);
    created.history_mode = ThreadHistoryMode::Paginated;
    store.create_thread(created).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source,
            items: vec![
                completed_user_message(source, "opening-message", "opening question"),
                started_turn(source, "turn-one"),
                completed_turn("turn-one"),
                compaction(Some(Vec::new()), Some(MultiAgentVersion::V2)),
                started_turn(source, "turn-two"),
                completed_turn("turn-two"),
            ],
        })
        .await
        .unwrap();

    let latest = store
        .prepare_fork(PrepareForkParams {
            thread_id: source,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    assert_eq!(latest.model_context.len(), 4);
    assert!(matches!(
        latest.model_context.get(1),
        Some(RolloutItem::Compacted(_))
    ));
    assert_eq!(
        latest.preview_before_compaction.as_deref(),
        Some("opening question")
    );
    let Some(RolloutItem::SessionMeta(session_meta)) = latest.model_context.first() else {
        panic!("expected session metadata");
    };
    assert_eq!(
        session_meta.meta.multi_agent_version,
        Some(MultiAgentVersion::V2)
    );

    let before_compaction = store
        .prepare_fork(PrepareForkParams {
            thread_id: source,
            boundary: ForkBoundary::ThroughTurn("turn-one".to_owned()),
        })
        .await
        .unwrap();
    assert!(before_compaction.preview_before_compaction.is_none());
    let Some(RolloutItem::SessionMeta(session_meta)) = before_compaction.model_context.first()
    else {
        panic!("expected session metadata");
    };
    assert_eq!(session_meta.meta.multi_agent_version, None);
}

#[tokio::test]
async fn prepare_fork_with_incomplete_compaction_keeps_full_replay() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let source = thread_id(631);
    let mut created = create_thread_params(source);
    created.history_mode = ThreadHistoryMode::Paginated;
    store.create_thread(created).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source,
            items: vec![
                completed_user_message(source, "opening-message", "opening question"),
                compaction(None, None),
                started_turn(source, "turn-one"),
                completed_turn("turn-one"),
            ],
        })
        .await
        .unwrap();

    let prepared = store
        .prepare_fork(PrepareForkParams {
            thread_id: source,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    assert_eq!(prepared.model_context.len(), 5);
    assert!(matches!(
        prepared.model_context.get(1),
        Some(RolloutItem::EventMsg {
            event: codex_protocol::protocol::EventMsg::ItemCompleted(_),
            ..
        })
    ));
    assert!(prepared.preview_before_compaction.is_none());
}

#[tokio::test]
async fn prepare_fork_resolves_inherited_history_and_physical_boundaries() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let root = thread_id(640);
    let mut root_params = create_thread_params(root);
    root_params.history_mode = ThreadHistoryMode::Paginated;
    store.create_thread(root_params).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: root,
            items: vec![started_turn(root, "turn-one"), completed_turn("turn-one")],
        })
        .await
        .unwrap();
    let root_fork = store
        .prepare_fork(PrepareForkParams {
            thread_id: root,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();

    let child = thread_id(641);
    store
        .create_thread(forked_thread_params(child, root, root_fork.history_base))
        .await
        .unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: child,
            items: vec![started_turn(child, "turn-two"), completed_turn("turn-two")],
        })
        .await
        .unwrap();
    let child_latest = store
        .prepare_fork(PrepareForkParams {
            thread_id: child,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    assert_eq!(child_latest.source_thread_id, child);
    assert_eq!(child_latest.model_context.len(), 5);
    let child_base = child_latest.history_base.unwrap();
    assert_eq!(child_base.thread_id, child);
    assert_eq!(child_base.end_ordinal_exclusive, 6);
    let Some(RolloutItem::SessionMeta(session_meta)) = child_latest.model_context.first() else {
        panic!("expected session metadata");
    };
    assert_eq!(session_meta.meta.id, child);

    for boundary in [
        ForkBoundary::ThroughTurn("turn-one".to_owned()),
        ForkBoundary::BeforeTurn("turn-two".to_owned()),
    ] {
        let prepared = store
            .prepare_fork(PrepareForkParams {
                thread_id: child,
                boundary,
            })
            .await
            .unwrap();
        let base = prepared.history_base.unwrap();
        assert_eq!(base.thread_id, root);
        assert_eq!(base.end_ordinal_exclusive, 3);
        assert_eq!(prepared.model_context.len(), 3);
    }
    let before_root = store
        .prepare_fork(PrepareForkParams {
            thread_id: child,
            boundary: ForkBoundary::BeforeTurn("turn-one".to_owned()),
        })
        .await
        .unwrap();
    assert!(before_root.history_base.is_none());
    assert_eq!(before_root.model_context.len(), 1);

    let grandchild = thread_id(642);
    store
        .create_thread(forked_thread_params(
            grandchild,
            child,
            child_latest.history_base,
        ))
        .await
        .unwrap();
}

#[tokio::test]
async fn prepare_fork_skips_empty_segments_and_rejects_foreign_bases() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let root = thread_id(643);
    let mut root_params = create_thread_params(root);
    root_params.history_mode = ThreadHistoryMode::Paginated;
    store.create_thread(root_params).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: root,
            items: vec![started_turn(root, "turn-one"), completed_turn("turn-one")],
        })
        .await
        .unwrap();
    let root_fork = store
        .prepare_fork(PrepareForkParams {
            thread_id: root,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    let child = thread_id(644);
    store
        .create_thread(forked_thread_params(child, root, root_fork.history_base))
        .await
        .unwrap();

    let child_latest = store
        .prepare_fork(PrepareForkParams {
            thread_id: child,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    let normalized = child_latest.history_base.unwrap();
    assert_eq!(normalized.thread_id, root);
    assert_eq!(normalized.end_ordinal_exclusive, 3);
    assert_eq!(child_latest.model_context.len(), 3);

    let grandchild = thread_id(645);
    store
        .create_thread(forked_thread_params(
            grandchild,
            child,
            child_latest.history_base,
        ))
        .await
        .unwrap();
    let grandchild_latest = store
        .prepare_fork(PrepareForkParams {
            thread_id: grandchild,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    assert_eq!(grandchild_latest.history_base.unwrap().thread_id, root);
    assert_eq!(grandchild_latest.model_context.len(), 3);

    let foreign = thread_id(646);
    let mut foreign_params = create_thread_params(foreign);
    foreign_params.history_mode = ThreadHistoryMode::Paginated;
    store.create_thread(foreign_params).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: foreign,
            items: vec![
                started_turn(foreign, "foreign-turn"),
                completed_turn("foreign-turn"),
            ],
        })
        .await
        .unwrap();
    let foreign_fork = store
        .prepare_fork(PrepareForkParams {
            thread_id: foreign,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    let rejected = thread_id(647);
    assert!(matches!(
        store
            .create_thread(forked_thread_params(
                rejected,
                grandchild,
                foreign_fork.history_base,
            ))
            .await
            .err()
            .unwrap(),
        ThreadStoreError::InvalidRequest { .. }
    ));
}

#[tokio::test]
async fn revert_creates_rollout_segments_and_hides_suffix_across_repeated_reverts() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(650);
    let mut created = create_thread_params(thread);
    created.history_mode = ThreadHistoryMode::Paginated;
    store.create_thread(created).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![
                started_turn(thread, "turn-one"),
                completed_turn("turn-one"),
                started_turn(thread, "turn-two"),
                completed_turn("turn-two"),
            ],
        })
        .await
        .unwrap();
    let original_tail = store
        .read_original_history(thread, OriginalHistoryRequest::Tail)
        .await
        .unwrap()
        .end;

    store
        .revert_thread(RevertThreadParams {
            thread_id: thread,
            before_turn_id: "turn-two".to_owned(),
            multi_agent_version: None,
        })
        .await
        .unwrap();
    let history = store
        .load_history(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap();
    assert_eq!(history.items.len(), 3);
    assert!(matches!(
        store
            .read_original_history(thread, OriginalHistoryRequest::Tail)
            .await
            .err()
            .unwrap(),
        ThreadStoreError::Unsupported { .. }
    ));
    let turns = store
        .list_turns(codex_thread_store::ListTurnsParams {
            thread_id: thread,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: codex_thread_store::SortDirection::Asc,
            items_view: codex_thread_store::StoredTurnItemsView::Summary,
        })
        .await
        .unwrap();
    assert_eq!(turns.turns.len(), 1);
    assert_eq!(turns.turns[0].turn_id, "turn-one");

    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![
                started_turn(thread, "turn-three"),
                completed_turn("turn-three"),
            ],
        })
        .await
        .unwrap();
    let latest = store
        .prepare_fork(PrepareForkParams {
            thread_id: thread,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    let replacement_base = latest.history_base.unwrap();
    assert_ne!(replacement_base.thread_id, thread);
    assert_ne!(replacement_base.thread_id, original_tail.thread_id);
    assert_eq!(replacement_base.end_ordinal_exclusive, 6);
    assert_eq!(latest.model_context.len(), 5);

    store
        .revert_thread(RevertThreadParams {
            thread_id: thread,
            before_turn_id: "turn-one".to_owned(),
            multi_agent_version: None,
        })
        .await
        .unwrap();
    let empty = store
        .load_history(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap();
    assert_eq!(empty.items.len(), 1);
    let empty_fork = store
        .prepare_fork(PrepareForkParams {
            thread_id: thread,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    assert!(empty_fork.history_base.is_none());
    assert_eq!(empty_fork.model_context.len(), 1);
}

#[tokio::test]
async fn revert_preserves_multi_agent_version_and_rejects_invalid_requests() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(651);
    let mut created = create_thread_params(thread);
    created.history_mode = ThreadHistoryMode::Paginated;
    created.multi_agent_version = Some(MultiAgentVersion::V1);
    store.create_thread(created).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![
                started_turn(thread, "turn-one"),
                completed_turn("turn-one"),
                started_turn(thread, "turn-two"),
                completed_turn("turn-two"),
            ],
        })
        .await
        .unwrap();
    store
        .revert_thread(RevertThreadParams {
            thread_id: thread,
            before_turn_id: "turn-two".to_owned(),
            multi_agent_version: Some(MultiAgentVersion::V2),
        })
        .await
        .unwrap();
    let first = store
        .prepare_fork(PrepareForkParams {
            thread_id: thread,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    let Some(RolloutItem::SessionMeta(session_meta)) = first.model_context.first() else {
        panic!("expected session metadata");
    };
    assert_eq!(
        session_meta.meta.multi_agent_version,
        Some(MultiAgentVersion::V2)
    );

    store
        .revert_thread(RevertThreadParams {
            thread_id: thread,
            before_turn_id: "turn-one".to_owned(),
            multi_agent_version: None,
        })
        .await
        .unwrap();
    let second = store
        .prepare_fork(PrepareForkParams {
            thread_id: thread,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap();
    let Some(RolloutItem::SessionMeta(session_meta)) = second.model_context.first() else {
        panic!("expected session metadata");
    };
    assert_eq!(
        session_meta.meta.multi_agent_version,
        Some(MultiAgentVersion::V2)
    );
    assert!(matches!(
        store
            .revert_thread(RevertThreadParams {
                thread_id: thread,
                before_turn_id: "missing".to_owned(),
                multi_agent_version: None,
            })
            .await
            .err()
            .unwrap(),
        ThreadStoreError::InvalidRequest { .. }
    ));

    let legacy = thread_id(652);
    store
        .create_thread(create_thread_params(legacy))
        .await
        .unwrap();
    assert!(matches!(
        store
            .revert_thread(RevertThreadParams {
                thread_id: legacy,
                before_turn_id: "turn-one".to_owned(),
                multi_agent_version: None,
            })
            .await
            .err()
            .unwrap(),
        ThreadStoreError::Unsupported {
            operation: "revert_thread"
        }
    ));
    store
        .archive_thread(ArchiveThreadParams { thread_id: thread })
        .await
        .unwrap();
    assert!(matches!(
        store
            .revert_thread(RevertThreadParams {
                thread_id: thread,
                before_turn_id: "turn-one".to_owned(),
                multi_agent_version: None,
            })
            .await
            .err()
            .unwrap(),
        ThreadStoreError::ThreadNotFound { .. }
    ));
}

#[tokio::test]
async fn list_threads_sorts_paginates_and_filters_archives() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let start = TimeZone::from_utc_datetime(
        &chrono::Utc,
        &chrono::NaiveDate::from_ymd_opt(2026, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap(),
    );
    for (offset, name) in [(0, "alpha"), (1, "beta"), (2, "gamma")] {
        let thread = thread_id(400 + offset);
        store
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
        store
            .update_thread_metadata(UpdateThreadMetadataParams {
                thread_id: thread,
                patch: ThreadMetadataPatch {
                    name: Some(Some(name.to_owned())),
                    created_at: Some(start + Duration::days(offset as i64)),
                    ..ThreadMetadataPatch::default()
                },
                include_archived: false,
            })
            .await
            .unwrap();
    }
    let mut params = list_params();
    params.page_size = 2;
    let first_page = store.list_threads(params.clone()).await.unwrap();
    assert_eq!(first_page.items.len(), 2);
    assert_eq!(first_page.items[0].name.as_deref(), Some("alpha"));
    assert_eq!(first_page.items[1].name.as_deref(), Some("beta"));
    let cursor = first_page.next_cursor.unwrap();
    params.cursor = Some(cursor);
    let second_page = store.list_threads(params).await.unwrap();
    assert_eq!(second_page.items.len(), 1);
    assert_eq!(second_page.items[0].name.as_deref(), Some("gamma"));
    assert!(second_page.next_cursor.is_none());

    store
        .archive_thread(ArchiveThreadParams {
            thread_id: thread_id(402),
        })
        .await
        .unwrap();
    let mut archived_params = list_params();
    archived_params.archived = true;
    let archived = store.list_threads(archived_params).await.unwrap();
    assert_eq!(archived.items.len(), 1);
    assert_eq!(archived.items[0].name.as_deref(), Some("gamma"));
    assert_eq!(
        store.list_threads(list_params()).await.unwrap().items.len(),
        2
    );
}

#[tokio::test]
async fn list_threads_applies_provider_cwd_and_search_filters() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    for (thread, provider, cwd, preview) in [
        (thread_id(410), "provider-a", "workspaces/a", "alpha fact"),
        (thread_id(411), "provider-b", "workspaces/b", "other"),
    ] {
        store
            .create_thread(create_thread_params(thread))
            .await
            .unwrap();
        store
            .update_thread_metadata(UpdateThreadMetadataParams {
                thread_id: thread,
                patch: ThreadMetadataPatch {
                    model_provider: Some(provider.to_owned()),
                    cwd: Some(std::path::PathBuf::from(cwd)),
                    preview: Some(preview.to_owned()),
                    ..ThreadMetadataPatch::default()
                },
                include_archived: false,
            })
            .await
            .unwrap();
    }
    let mut params = list_params();
    params.model_providers = Some(vec!["provider-a".to_owned()]);
    let provider_page = store.list_threads(params).await.unwrap();
    assert_eq!(provider_page.items.len(), 1);
    assert_eq!(provider_page.items[0].model_provider, "provider-a");

    let mut params = list_params();
    params.cwd_filters = Some(vec![std::path::PathBuf::from("workspaces/a")]);
    assert_eq!(store.list_threads(params).await.unwrap().items.len(), 1);
    let mut params = list_params();
    params.search_term = Some("alpha".to_owned());
    assert_eq!(store.list_threads(params).await.unwrap().items.len(), 1);
}

#[tokio::test]
async fn list_threads_honors_spawn_and_attached_relationships() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let parent = thread_id(420);
    let child = thread_id(421);
    let grandchild = thread_id(422);
    let attached = thread_id(423);
    for (thread, parent_id, forked_from, attached_thread) in [
        (parent, None, None, false),
        (child, Some(parent), None, false),
        (grandchild, Some(child), None, false),
        (attached, None, Some(parent), true),
    ] {
        let mut created = create_thread_params(thread);
        created.parent_thread_id = parent_id;
        created.forked_from_id = forked_from;
        created.attached_thread = attached_thread;
        store.create_thread(created).await.unwrap();
    }
    let mut params = list_params();
    params.relation_filter = Some(codex_thread_store::ThreadRelationFilter::DirectChildrenOf(
        parent,
    ));
    let direct = store.list_threads(params.clone()).await.unwrap();
    assert_eq!(direct.items.len(), 1);
    assert_eq!(direct.items[0].thread_id, child);

    params.relation_filter = Some(codex_thread_store::ThreadRelationFilter::DescendantsOf(
        parent,
    ));
    let descendants = store.list_threads(params.clone()).await.unwrap();
    assert_eq!(descendants.items.len(), 2);
    assert!(
        descendants
            .items
            .iter()
            .any(|thread| thread.thread_id == child)
    );
    assert!(
        descendants
            .items
            .iter()
            .any(|thread| thread.thread_id == grandchild)
    );

    params.relation_filter = Some(codex_thread_store::ThreadRelationFilter::AttachedThreadsOf(
        parent,
    ));
    let attached_page = store.list_threads(params.clone()).await.unwrap();
    assert_eq!(attached_page.items.len(), 1);
    assert_eq!(attached_page.items[0].thread_id, attached);

    params.relation_filter = None;
    assert_eq!(
        store
            .list_threads(params.clone())
            .await
            .unwrap()
            .items
            .len(),
        3
    );
    params.relation_filter = Some(codex_thread_store::ThreadRelationFilter::IncludeAttached);
    assert_eq!(store.list_threads(params).await.unwrap().items.len(), 4);
}

fn list_params() -> codex_thread_store::ListThreadsParams {
    codex_thread_store::ListThreadsParams {
        included_thread_ids: None,
        page_size: 50,
        cursor: None,
        sort_key: codex_thread_store::ThreadSortKey::CreatedAt,
        sort_direction: codex_thread_store::SortDirection::Asc,
        allowed_sources: Vec::new(),
        model_providers: None,
        cwd_filters: None,
        section: None,
        project_id: None,
        archived: false,
        search_term: None,
        relation_filter: None,
        use_state_db_only: false,
    }
}

#[tokio::test]
async fn create_persists_parent_and_fork_as_kogwistar_edges() {
    let backend = backend();
    let store = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let parent = thread_id(110);
    let fork = thread_id(111);
    let child = thread_id(112);
    let mut created = create_thread_params(child);
    created.parent_thread_id = Some(parent);
    created.forked_from_id = Some(fork);
    store.create_thread(created).await.unwrap();

    let edges = backend
        .graph_projection_records(GraphProjectionRead {
            scope: GraphScope {
                namespace: "codex".to_owned(),
                workspace_id: Some("workspace-a".to_owned()),
                graph_space: Some("codex".to_owned()),
            },
            table: "gke_edges".to_owned(),
            ids: None,
            metadata: MetadataFilter::default(),
            limit: 100,
        })
        .await
        .unwrap();
    let mut kinds = edges
        .into_iter()
        .filter_map(|edge| {
            edge.metadata
                .get("codex_kind")
                .and_then(|value| value.as_str())
                .map(str::to_owned)
        })
        .collect::<Vec<_>>();
    kinds.sort();
    assert_eq!(
        kinds,
        vec!["codex.thread.forked_from", "codex.thread.parent"]
    );
}

#[tokio::test]
async fn cloned_stores_preserve_atomic_append_order_and_missing_threads_fail() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(120);
    store
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    let initial_revision = store
        .load_history(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap()
        .revision;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: Vec::new(),
        })
        .await
        .unwrap();

    let mut tasks = Vec::new();
    for _ in 0..8 {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            store
                .append_items(AppendThreadItemsParams {
                    thread_id: thread,
                    items: vec![RolloutItem::DynamicToolsUpdated {
                        thread_id: thread,
                        tools: Vec::new(),
                    }],
                })
                .await
        }));
    }
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    let history = store
        .load_history(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap();
    assert_eq!(history.items.len(), 9);
    assert_ne!(history.revision, initial_revision);

    let missing = store
        .append_items(AppendThreadItemsParams {
            thread_id: thread_id(121),
            items: vec![RolloutItem::DynamicToolsUpdated {
                thread_id: thread_id(121),
                tools: Vec::new(),
            }],
        })
        .await
        .unwrap_err();
    assert!(matches!(missing, ThreadStoreError::ThreadNotFound { .. }));
}

#[tokio::test]
async fn unimplemented_thread_operations_fail_closed() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(130);
    let created = create_thread_params(thread);
    store.create_thread(created.clone()).await.unwrap();
    let revert = store
        .revert_thread(RevertThreadParams {
            thread_id: thread,
            before_turn_id: "turn-1".to_owned(),
            multi_agent_version: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        revert,
        ThreadStoreError::Unsupported {
            operation: "revert_thread"
        }
    ));
    let prepare_fork = store
        .prepare_fork(PrepareForkParams {
            thread_id: thread,
            boundary: ForkBoundary::Latest,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        prepare_fork,
        ThreadStoreError::Unsupported {
            operation: "prepare_fork"
        }
    ));
}

#[tokio::test]
async fn metadata_patch_merges_and_clears_fields_without_noop_writes() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(140);
    store
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();

    let updated = store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id: thread,
            patch: ThreadMetadataPatch {
                name: Some(Some("renamed thread".to_owned())),
                preview: Some("preview text".to_owned()),
                model_provider: Some("patched-provider".to_owned()),
                first_user_message: Some("hello".to_owned()),
                ..ThreadMetadataPatch::default()
            },
            include_archived: false,
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.name.as_deref(), Some("renamed thread"));
    assert_eq!(updated.preview, "preview text");
    assert_eq!(updated.model_provider, "patched-provider");
    assert_eq!(updated.first_user_message.as_deref(), Some("hello"));

    let noop = store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id: thread,
            patch: ThreadMetadataPatch::default(),
            include_archived: false,
        })
        .await
        .unwrap();
    assert!(noop.is_none());

    let cleared = store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id: thread,
            patch: ThreadMetadataPatch {
                name: Some(None),
                ..ThreadMetadataPatch::default()
            },
            include_archived: false,
        })
        .await
        .unwrap()
        .unwrap();
    assert!(cleared.name.is_none());
    assert_eq!(cleared.preview, "preview text");
}

#[tokio::test]
async fn archive_unarchive_enforces_visibility_and_metadata_eligibility() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(150);
    store
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    store
        .archive_thread(ArchiveThreadParams { thread_id: thread })
        .await
        .unwrap();

    assert!(matches!(
        store
            .read_thread(ReadThreadParams {
                thread_id: thread,
                include_archived: false,
                include_history: false,
            })
            .await
            .unwrap_err(),
        ThreadStoreError::ThreadNotFound { .. }
    ));
    let archived = store
        .read_thread(ReadThreadParams {
            thread_id: thread,
            include_archived: true,
            include_history: false,
        })
        .await
        .unwrap();
    assert!(archived.archived_at.is_some());
    assert!(matches!(
        store
            .update_thread_metadata(UpdateThreadMetadataParams {
                thread_id: thread,
                patch: ThreadMetadataPatch {
                    preview: Some("not allowed".to_owned()),
                    ..ThreadMetadataPatch::default()
                },
                include_archived: false,
            })
            .await
            .unwrap_err(),
        ThreadStoreError::ThreadNotFound { .. }
    ));

    let restored = store
        .unarchive_thread(ArchiveThreadParams { thread_id: thread })
        .await
        .unwrap();
    assert!(restored.archived_at.is_none());
    assert!(
        store
            .read_thread(ReadThreadParams {
                thread_id: thread,
                include_archived: false,
                include_history: false,
            })
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn delete_tombstones_thread_items_and_lineage_edges_atomically() {
    let backend = backend();
    let store = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let thread = thread_id(160);
    let mut created = create_thread_params(thread);
    created.parent_thread_id = Some(thread_id(161));
    created.forked_from_id = Some(thread_id(162));
    store.create_thread(created).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::DynamicToolsUpdated {
                thread_id: thread,
                tools: Vec::new(),
            }],
        })
        .await
        .unwrap();

    store
        .delete_thread(DeleteThreadParams { thread_id: thread })
        .await
        .unwrap();
    assert!(matches!(
        store
            .load_history(LoadThreadHistoryParams {
                thread_id: thread,
                include_archived: true,
            })
            .await
            .unwrap_err(),
        ThreadStoreError::ThreadNotFound { .. }
    ));
    assert!(matches!(
        store
            .delete_thread(DeleteThreadParams { thread_id: thread })
            .await
            .unwrap_err(),
        ThreadStoreError::ThreadNotFound { .. }
    ));

    for table in ["gke_nodes", "gke_edges"] {
        let records = backend
            .graph_projection_records(GraphProjectionRead {
                scope: GraphScope {
                    namespace: "codex".to_owned(),
                    workspace_id: Some("workspace-a".to_owned()),
                    graph_space: Some("codex".to_owned()),
                },
                table: table.to_owned(),
                ids: None,
                metadata: MetadataFilter::default(),
                limit: 100,
            })
            .await
            .unwrap();
        let owned = records
            .into_iter()
            .filter(|record| {
                record
                    .metadata
                    .get("thread_id")
                    .and_then(|value| value.as_str())
                    == Some(thread.to_string().as_str())
                    || record
                        .metadata
                        .get("child_thread_id")
                        .and_then(|value| value.as_str())
                        == Some(thread.to_string().as_str())
            })
            .collect::<Vec<_>>();
        assert!(!owned.is_empty());
        assert!(owned.iter().all(|record| {
            record
                .metadata
                .get("lifecycle_status")
                .and_then(|value| value.as_str())
                == Some("tombstoned")
        }));
    }
}

#[tokio::test]
async fn canonical_resume_snapshot_refreshes_from_authoritative_history() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(300);
    let created = create_thread_params(thread);
    store.create_thread(created.clone()).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::DynamicToolsUpdated {
                thread_id: thread,
                tools: Vec::new(),
            }],
        })
        .await
        .unwrap();
    let snapshot = store
        .load_history(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::DynamicToolsUpdated {
                thread_id: thread,
                tools: Vec::new(),
            }],
        })
        .await
        .unwrap();

    let resumed = store
        .resume_thread(ResumeThreadParams {
            thread_id: thread,
            rollout_path: None,
            history: Some(Arc::new(snapshot.items.clone())),
            history_revision: snapshot.revision,
            include_archived: false,
            metadata: created.metadata,
        })
        .await
        .unwrap();
    assert_eq!(resumed.len(), 3);
}

#[tokio::test]
async fn explicit_resume_history_replaces_existing_items() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(310);
    let created = create_thread_params(thread);
    store.create_thread(created.clone()).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::DynamicToolsUpdated {
                thread_id: thread,
                tools: Vec::new(),
            }],
        })
        .await
        .unwrap();

    let resumed = store
        .resume_thread(ResumeThreadParams {
            thread_id: thread,
            rollout_path: None,
            history: Some(Arc::new(Vec::new())),
            history_revision: None,
            include_archived: false,
            metadata: created.metadata,
        })
        .await
        .unwrap();
    assert!(resumed.is_empty());
    let current = store
        .load_history(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap();
    assert!(current.items.is_empty());
}

#[tokio::test]
async fn rollout_path_latest_context_and_revision_support_recovery() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(320);
    let created = create_thread_params(thread);
    store.create_thread(created.clone()).await.unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![RolloutItem::DynamicToolsUpdated {
                thread_id: thread,
                tools: Vec::new(),
            }],
        })
        .await
        .unwrap();
    let rollout_path = std::path::PathBuf::from("rollouts/recovery.jsonl");
    store
        .resume_thread(ResumeThreadParams {
            thread_id: thread,
            rollout_path: Some(rollout_path.clone()),
            history: None,
            history_revision: None,
            include_archived: false,
            metadata: created.metadata,
        })
        .await
        .unwrap();

    let recovered = store
        .read_thread_by_rollout_path(ReadThreadByRolloutPathParams {
            rollout_path,
            include_archived: false,
            include_history: true,
        })
        .await
        .unwrap();
    assert_eq!(recovered.history.as_ref().unwrap().items.len(), 2);
    let latest = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id: thread,
            include_archived: false,
        })
        .await
        .unwrap();
    assert_eq!(latest.items.len(), 2);
    let revision = latest.revision.unwrap();
    assert!(
        store
            .is_model_context_current(
                LoadThreadHistoryParams {
                    thread_id: thread,
                    include_archived: false,
                },
                revision,
            )
            .await
            .unwrap()
    );
    assert!(
        !store
            .is_model_context_current(
                LoadThreadHistoryParams {
                    thread_id: thread,
                    include_archived: false,
                },
                "stale".to_owned(),
            )
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn resume_import_without_canonical_thread_fails_closed() {
    let store = KogwistarThreadStore::new(backend(), "workspace-a");
    let thread = thread_id(330);
    let created = create_thread_params(thread);
    let error = store
        .resume_thread(ResumeThreadParams {
            thread_id: thread,
            rollout_path: None,
            history: Some(Arc::new(Vec::new())),
            history_revision: None,
            include_archived: false,
            metadata: created.metadata,
        })
        .await
        .unwrap_err();
    assert!(matches!(error, ThreadStoreError::ThreadNotFound { .. }));
}
