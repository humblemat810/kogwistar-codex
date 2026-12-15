use std::collections::BTreeMap;

use codex_protocol::protocol::EventMsg;
use codex_rollout::RolloutItem;
use codex_thread_store::{
    ItemPage, ItemSortKey, ListItemsParams, ListItemsPosition, ListTurnsParams, SortDirection,
    StoredThreadItem, StoredTurn, StoredTurnError, StoredTurnItemsView, StoredTurnStatus,
    ThreadHistoryHead, TurnPage,
};

pub(crate) fn list_turns(
    history: &[RolloutItem],
    params: ListTurnsParams,
    revision: String,
) -> TurnPage {
    let mut turns = project_turns(history);
    if params.sort_direction == SortDirection::Desc {
        turns.reverse();
    }
    if let Some(cursor) = &params.cursor
        && let Some(position) = turns.iter().position(|turn| turn.turn_id == *cursor)
    {
        turns = turns.into_iter().skip(position + 1).collect();
    }
    let next_cursor = if turns.len() > params.page_size && params.page_size > 0 {
        turns
            .get(params.page_size - 1)
            .and_then(|turn| turn.cursor.clone())
    } else {
        None
    };
    let backwards_cursor = turns.first().and_then(|turn| turn.cursor.clone());
    turns.truncate(params.page_size);
    if params.items_view == StoredTurnItemsView::NotLoaded {
        for turn in &mut turns {
            turn.items.clear();
            turn.items_view = StoredTurnItemsView::NotLoaded;
        }
    }
    TurnPage {
        turns,
        items_revision: Some(revision),
        next_cursor,
        backwards_cursor,
    }
}

pub(crate) fn list_items(history: &[RolloutItem], params: ListItemsParams) -> ItemPage {
    let mut items = project_turns(history)
        .into_iter()
        .filter(|turn| {
            params
                .turn_id
                .as_ref()
                .is_none_or(|turn_id| turn_id == &turn.turn_id)
        })
        .flat_map(|turn| turn.items)
        .collect::<Vec<_>>();
    if let Some(item_ids) = &params.item_ids {
        items.retain(|item| item_ids.contains(&item.item_id));
    }
    items.retain(|item| {
        params
            .after_updated_at_ordinal
            .is_none_or(|after| item.updated_at_ordinal > after)
            && params
                .before_updated_at_ordinal
                .is_none_or(|before| item.updated_at_ordinal <= before)
    });
    items.sort_by(|left, right| match params.sort_key {
        ItemSortKey::CreatedAtOrdinal => left.created_at_ms.cmp(&right.created_at_ms),
        ItemSortKey::UpdatedAtOrdinal => left.updated_at_ordinal.cmp(&right.updated_at_ordinal),
    });
    if params.sort_direction == SortDirection::Desc {
        items.reverse();
    }
    if let Some(position) = &params.position {
        match position {
            ListItemsPosition::Cursor(cursor) => {
                if let Some(index) = items.iter().position(|item| item.item_id == *cursor) {
                    items = items.into_iter().skip(index + 1).collect();
                }
            }
            ListItemsPosition::ItemAnchor { item_id } => {
                if let Some(index) = items.iter().position(|item| item.item_id == *item_id) {
                    items = items.into_iter().skip(index).collect();
                }
            }
        }
    }
    let next_cursor = if items.len() > params.page_size && params.page_size > 0 {
        items
            .get(params.page_size - 1)
            .map(|item| item.item_id.clone())
    } else {
        None
    };
    let backwards_cursor = items.first().map(|item| item.item_id.clone());
    items.truncate(params.page_size);
    ItemPage {
        items,
        next_cursor,
        backwards_cursor,
    }
}

pub(crate) fn history_head(history: &[RolloutItem]) -> ThreadHistoryHead {
    let turns = project_turns(history);
    let latest_turn = turns.last();
    let latest_item = turns.iter().flat_map(|turn| turn.items.iter()).last();
    ThreadHistoryHead {
        turns_backwards_cursor: latest_turn.and_then(|turn| turn.cursor.clone()),
        items_backwards_cursor: latest_item.map(|item| item.item_id.clone()),
        items_revision: None,
    }
}

fn project_turns(history: &[RolloutItem]) -> Vec<StoredTurn> {
    let mut turns = Vec::<StoredTurn>::new();
    let mut turn_indexes = BTreeMap::<String, usize>::new();
    for (ordinal, rollout_item) in history.iter().enumerate() {
        let ordinal = ordinal as u64;
        match rollout_item {
            RolloutItem::EventMsg {
                event: EventMsg::TurnStarted(event),
                ..
            } => {
                let turn = StoredTurn {
                    metadata_position: Some(ordinal as i64),
                    cursor: Some(event.turn_id.clone()),
                    turn_id: event.turn_id.clone(),
                    client_turn_id: event.client_turn_id.clone(),
                    root_turn_id: event.root_turn_id.clone(),
                    items: Vec::new(),
                    items_view: StoredTurnItemsView::Summary,
                    status: StoredTurnStatus::InProgress,
                    error: None,
                    started_at: event.started_at,
                    completed_at: None,
                    duration_ms: None,
                };
                upsert_turn(&mut turns, &mut turn_indexes, turn);
            }
            RolloutItem::EventMsg {
                event: EventMsg::ItemStarted(event),
                ..
            } => {
                let item = StoredThreadItem {
                    turn_id: event.turn_id.clone(),
                    item_id: event.item.id(),
                    updated_at_ordinal: ordinal,
                    created_at_ms: event.started_at_ms,
                    started_at_ms: Some(event.started_at_ms),
                    completed_at_ms: None,
                    item_json: serde_json::to_vec(&event.item).unwrap_or_default(),
                };
                upsert_item(&mut turns, &mut turn_indexes, event.turn_id.clone(), item);
            }
            RolloutItem::EventMsg {
                event: EventMsg::ItemCompleted(event),
                ..
            } => {
                let app_item = codex_app_server_protocol::ThreadItem::from(event);
                let item = StoredThreadItem {
                    turn_id: event.turn_id.clone(),
                    item_id: app_item.id().to_owned(),
                    updated_at_ordinal: ordinal,
                    created_at_ms: event.started_at_ms.unwrap_or(event.completed_at_ms),
                    started_at_ms: event.started_at_ms,
                    completed_at_ms: Some(event.completed_at_ms),
                    item_json: serde_json::to_vec(&app_item).unwrap_or_default(),
                };
                upsert_item(&mut turns, &mut turn_indexes, event.turn_id.clone(), item);
            }
            RolloutItem::EventMsg {
                event: EventMsg::TurnComplete(event),
                ..
            } => {
                if let Some(turn) = turn_mut(&mut turns, &turn_indexes, &event.turn_id) {
                    turn.completed_at = event.completed_at;
                    turn.duration_ms = event.duration_ms;
                    turn.status = if event
                        .error
                        .as_ref()
                        .is_some_and(|error| error.affects_turn_status())
                    {
                        StoredTurnStatus::Failed
                    } else {
                        StoredTurnStatus::Completed
                    };
                    turn.error = event.error.as_ref().map(stored_turn_error);
                }
            }
            RolloutItem::EventMsg {
                event: EventMsg::TurnAborted(event),
                ..
            } => {
                if let Some(turn) = event
                    .turn_id
                    .as_deref()
                    .and_then(|turn_id| turn_mut(&mut turns, &turn_indexes, turn_id))
                {
                    turn.completed_at = event.completed_at;
                    turn.duration_ms = event.duration_ms;
                    turn.status = StoredTurnStatus::Interrupted;
                    turn.error = event.error.as_ref().map(stored_turn_error);
                }
            }
            RolloutItem::EventMsg {
                event: EventMsg::Error(error),
                ..
            } if error.affects_turn_status() => {
                if let Some(turn) = turns.last_mut() {
                    turn.status = StoredTurnStatus::Failed;
                    turn.error = Some(stored_turn_error(error));
                }
            }
            _ => {}
        }
    }
    turns
}

fn upsert_turn(
    turns: &mut Vec<StoredTurn>,
    turn_indexes: &mut BTreeMap<String, usize>,
    turn: StoredTurn,
) {
    if let Some(index) = turn_indexes.get(&turn.turn_id).copied() {
        turns[index] = turn;
    } else {
        turn_indexes.insert(turn.turn_id.clone(), turns.len());
        turns.push(turn);
    }
}

fn upsert_item(
    turns: &mut Vec<StoredTurn>,
    turn_indexes: &mut BTreeMap<String, usize>,
    turn_id: String,
    item: StoredThreadItem,
) {
    if !turn_indexes.contains_key(&turn_id) {
        upsert_turn(
            turns,
            turn_indexes,
            StoredTurn {
                metadata_position: None,
                cursor: Some(turn_id.clone()),
                turn_id: turn_id.clone(),
                client_turn_id: None,
                root_turn_id: None,
                items: Vec::new(),
                items_view: StoredTurnItemsView::Summary,
                status: StoredTurnStatus::InProgress,
                error: None,
                started_at: None,
                completed_at: None,
                duration_ms: None,
            },
        );
    }
    if let Some(turn) = turn_mut(turns, turn_indexes, &turn_id) {
        if let Some(existing) = turn
            .items
            .iter_mut()
            .find(|existing| existing.item_id == item.item_id)
        {
            *existing = item;
        } else {
            turn.items.push(item);
        }
    }
}

fn turn_mut<'a>(
    turns: &'a mut [StoredTurn],
    turn_indexes: &BTreeMap<String, usize>,
    turn_id: &str,
) -> Option<&'a mut StoredTurn> {
    turn_indexes.get(turn_id).map(|index| &mut turns[*index])
}

fn stored_turn_error(error: &codex_protocol::protocol::ErrorEvent) -> StoredTurnError {
    StoredTurnError {
        message: error.message.clone(),
        codex_error_info: error.codex_error_info.clone().map(Into::into),
        additional_details: None,
    }
}
