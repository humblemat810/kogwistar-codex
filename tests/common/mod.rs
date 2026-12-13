#![allow(dead_code)]

use std::sync::Arc;

use codex_protocol::ThreadId;
use kogwistar_store_memory::InMemoryStore;

pub fn backend() -> Arc<InMemoryStore> {
    Arc::new(InMemoryStore::default())
}

pub fn thread_id(value: u128) -> ThreadId {
    ThreadId::from_u128(value)
}
