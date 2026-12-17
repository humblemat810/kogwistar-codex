use codex_protocol::ThreadId;
use codex_protocol::protocol::HistoryPosition;
use codex_rollout::RolloutItem;
use codex_thread_store::{
    OriginalHistoryItem, OriginalHistoryRead, OriginalHistoryRequest, ThreadStoreError,
    ThreadStoreResult,
};

pub(crate) fn read(
    thread_id: ThreadId,
    history: &[RolloutItem],
    request: OriginalHistoryRequest,
) -> ThreadStoreResult<OriginalHistoryRead> {
    let positions = history_positions(thread_id, history)?;
    match request {
        OriginalHistoryRequest::Tail => Ok(OriginalHistoryRead {
            items: Vec::new(),
            end: positions[positions.len() - 1],
        }),
        OriginalHistoryRequest::After(start) => {
            read_between(history, &positions, start, positions[positions.len() - 1])
        }
        OriginalHistoryRequest::Range { start, end } => {
            read_between(history, &positions, start, end)
        }
    }
}

fn read_between(
    history: &[RolloutItem],
    positions: &[HistoryPosition],
    start: HistoryPosition,
    end: HistoryPosition,
) -> ThreadStoreResult<OriginalHistoryRead> {
    let start_index = position_index(start, positions)?;
    let end_index = position_index(end, positions)?;
    if start_index > end_index {
        return Err(invalid_position());
    }
    let items = history[start_index..end_index]
        .iter()
        .cloned()
        .zip(positions[start_index + 1..=end_index].iter().copied())
        .map(|(item, end)| OriginalHistoryItem { item, end })
        .collect();
    Ok(OriginalHistoryRead {
        items,
        end: positions[end_index],
    })
}

pub(crate) fn history_positions(
    thread_id: ThreadId,
    history: &[RolloutItem],
) -> ThreadStoreResult<Vec<HistoryPosition>> {
    let mut positions = Vec::with_capacity(history.len() + 1);
    let initial_ordinal = match history.first() {
        Some(RolloutItem::SessionMeta(meta)) => meta
            .meta
            .history_base
            .map_or(0, |base| base.end_ordinal_exclusive),
        _ => 0,
    };
    let mut current = HistoryPosition {
        thread_id,
        end_ordinal_exclusive: initial_ordinal,
        end_byte_offset: 0,
    };
    positions.push(current);
    for item in history {
        let encoded = serde_json::to_vec(item).map_err(|error| ThreadStoreError::Internal {
            message: format!("cannot encode original history item: {error}"),
        })?;
        current.end_ordinal_exclusive = current
            .end_ordinal_exclusive
            .checked_add(1)
            .ok_or_else(position_overflow)?;
        current.end_byte_offset = current
            .end_byte_offset
            .checked_add(u64::try_from(encoded.len()).map_err(|_| position_overflow())?)
            .and_then(|offset| offset.checked_add(1))
            .ok_or_else(position_overflow)?;
        positions.push(current);
    }
    Ok(positions)
}

pub(crate) fn position_index(
    position: HistoryPosition,
    positions: &[HistoryPosition],
) -> ThreadStoreResult<usize> {
    let initial_ordinal = positions
        .first()
        .map_or(0, |position| position.end_ordinal_exclusive);
    let relative_ordinal = position
        .end_ordinal_exclusive
        .checked_sub(initial_ordinal)
        .ok_or_else(invalid_position)?;
    let index = usize::try_from(relative_ordinal).map_err(|_| invalid_position())?;
    let actual = positions.get(index);
    if actual != Some(&position) {
        return Err(ThreadStoreError::InvalidRequest {
            message: format!(
                "original history position no longer applies: requested {position:?}, actual {actual:?}"
            ),
        });
    }
    Ok(index)
}

fn invalid_position() -> ThreadStoreError {
    ThreadStoreError::InvalidRequest {
        message: "original history position no longer applies".to_owned(),
    }
}

fn position_overflow() -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: "original history position overflow".to_owned(),
    }
}
