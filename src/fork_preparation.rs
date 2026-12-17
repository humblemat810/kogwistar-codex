use std::sync::Arc;

use codex_protocol::ThreadId;
use codex_protocol::items::TurnItem;
use codex_protocol::protocol::{EventMsg, HistoryPosition, user_message_preview};
use codex_rollout::{ModelContextScan, ModelContextScanProgress, RolloutItem};
use codex_thread_store::{ForkBoundary, PreparedFork, ThreadStoreError, ThreadStoreResult};

pub(crate) struct ForkHistorySegment {
    pub rollout_id: ThreadId,
    pub items: Vec<RolloutItem>,
}

pub(crate) fn prepare(
    thread_id: ThreadId,
    segments: &[ForkHistorySegment],
    boundary: ForkBoundary,
) -> ThreadStoreResult<PreparedFork> {
    let (history, history_bases) = flatten_segments(segments)?;
    let cutoff = match boundary {
        ForkBoundary::Latest => history.len(),
        ForkBoundary::ThroughTurn(turn_id) => through_turn(&history, &turn_id)?,
        ForkBoundary::BeforeTurn(turn_id) => before_turn(&history, &turn_id)?,
    };
    let history_base = history_bases[cutoff];
    let model_context = model_context(&history, cutoff)?;
    let preview_before_compaction = if history_base.is_some()
        && matches!(
            model_context.as_slice(),
            [RolloutItem::SessionMeta(_), RolloutItem::Compacted(_), ..]
        ) {
        first_user_preview(&history[..cutoff])
    } else {
        None
    };
    let mut fork =
        PreparedFork::with_source_revalidation(thread_id, history_base, Arc::new(model_context));
    fork.preview_before_compaction = preview_before_compaction;
    Ok(fork)
}

pub(crate) fn flatten_segments(
    segments: &[ForkHistorySegment],
) -> ThreadStoreResult<(Vec<RolloutItem>, Vec<Option<HistoryPosition>>)> {
    let Some(source) = segments.last() else {
        return Err(ThreadStoreError::Internal {
            message: "fork lineage has no segments".to_owned(),
        });
    };
    let Some(RolloutItem::SessionMeta(session_meta)) = source.items.first() else {
        return Err(ThreadStoreError::Internal {
            message: "fork source has no session header".to_owned(),
        });
    };
    let mut history = vec![RolloutItem::SessionMeta(session_meta.clone())];
    let mut history_bases = vec![None, None];
    for segment in segments {
        if !matches!(segment.items.first(), Some(RolloutItem::SessionMeta(_))) {
            return Err(ThreadStoreError::Internal {
                message: format!("fork segment {} has no session header", segment.rollout_id),
            });
        }
        let positions =
            crate::original_history::history_positions(segment.rollout_id, &segment.items)?;
        for (local_index, item) in segment.items.iter().enumerate().skip(1) {
            history.push(item.clone());
            history_bases.push(Some(positions[local_index + 1]));
        }
    }
    Ok((history, history_bases))
}

fn through_turn(history: &[RolloutItem], turn_id: &str) -> ThreadStoreResult<usize> {
    let mut started = false;
    let mut cutoff = None;
    for (index, item) in history.iter().enumerate() {
        match item {
            RolloutItem::EventMsg {
                event: EventMsg::TurnStarted(event),
                ..
            } if event.turn_id == turn_id => {
                started = true;
                cutoff = None;
            }
            RolloutItem::EventMsg {
                event: EventMsg::TurnComplete(event),
                ..
            } if started && event.turn_id == turn_id => {
                cutoff = Some(index + 1);
            }
            RolloutItem::EventMsg {
                event: EventMsg::TurnAborted(event),
                ..
            } if started && event.turn_id.as_deref() == Some(turn_id) => {
                cutoff = Some(index + 1);
            }
            _ => {}
        }
    }
    if started && cutoff.is_none() {
        return Err(ThreadStoreError::InvalidRequest {
            message: format!("turn {turn_id} is still in progress"),
        });
    }
    cutoff.ok_or_else(|| ThreadStoreError::InvalidRequest {
        message: format!("turn {turn_id} does not have a persisted completion boundary"),
    })
}

fn before_turn(history: &[RolloutItem], turn_id: &str) -> ThreadStoreResult<usize> {
    history
        .iter()
        .position(|item| {
            matches!(
                item,
                RolloutItem::EventMsg {
                    event: EventMsg::TurnStarted(event),
                    ..
                } if event.turn_id == turn_id
            )
        })
        .ok_or_else(|| ThreadStoreError::InvalidRequest {
            message: format!("turn {turn_id} does not have a persisted start boundary"),
        })
}

pub(crate) fn model_context(
    history: &[RolloutItem],
    cutoff: usize,
) -> ThreadStoreResult<Vec<RolloutItem>> {
    let Some(RolloutItem::SessionMeta(session_meta)) = history.first() else {
        return Err(ThreadStoreError::Internal {
            message: "fork history has no session header".to_owned(),
        });
    };
    let mut session_meta = session_meta.clone();
    let scoped = history.get(1..cutoff).unwrap_or(&[]);
    if session_meta.meta.multi_agent_version.is_none() {
        session_meta.meta.multi_agent_version = scoped
            .iter()
            .rev()
            .find_map(codex_rollout::resume_multi_agent_version);
    }
    let mut scan = ModelContextScan::default();
    for item in scoped.iter().rev().cloned() {
        if scan.push(item) == ModelContextScanProgress::Complete {
            break;
        }
    }
    let mut items = scan.finish();
    items.insert(0, RolloutItem::SessionMeta(session_meta));
    Ok(items)
}

fn first_user_preview(history: &[RolloutItem]) -> Option<String> {
    history.iter().find_map(|item| match item {
        RolloutItem::EventMsg {
            event: EventMsg::UserMessage(user),
            ..
        } => user_message_preview(user),
        RolloutItem::EventMsg {
            event: EventMsg::ItemCompleted(event),
            ..
        } => match &event.item {
            TurnItem::UserMessage(user) => {
                user_message_preview(&user.as_legacy_user_message_event())
            }
            _ => None,
        },
        _ => None,
    })
}
