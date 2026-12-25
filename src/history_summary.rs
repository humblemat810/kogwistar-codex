use codex_thread_store::StoredThreadHistory;
use serde_json::{Value, json};

pub fn history_summary(thread_id: impl Into<String>, history: &StoredThreadHistory) -> Value {
    json!({
        "type": "kogwistar.history",
        "thread_id": thread_id.into(),
        "items": history.items.len(),
        "revision": history.revision,
    })
}
