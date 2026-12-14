#![allow(dead_code)]

use std::sync::Arc;

use codex_protocol::ThreadId;
use codex_protocol::models::BaseInstructions;
use codex_protocol::protocol::{SessionSource, ThreadHistoryMode, ThreadMemoryMode};
use codex_thread_store::{CreateThreadParams, ThreadPersistenceMetadata};
use kogwistar_store_memory::InMemoryStore;

pub fn backend() -> Arc<InMemoryStore> {
    Arc::new(InMemoryStore::default())
}

pub fn thread_id(value: u128) -> ThreadId {
    ThreadId::from_u128(value)
}

pub fn create_thread_params(thread_id: ThreadId) -> CreateThreadParams {
    CreateThreadParams {
        creator_user_id: None,
        creator_account_id: None,
        session_id: thread_id.into(),
        thread_id,
        extra_config: None,
        forked_from_id: None,
        attached_thread: false,
        parent_thread_id: None,
        source: SessionSource::Exec,
        thread_source: None,
        originator: "kogwistar-test".to_owned(),
        base_instructions: BaseInstructions::default(),
        dynamic_tools: Vec::new(),
        selected_capability_roots: Vec::new(),
        multi_agent_version: None,
        history_mode: ThreadHistoryMode::Legacy,
        history_base: None,
        last_inherited_turn_id: None,
        inherited_history_visibility: Default::default(),
        subagent_history_start_ordinal: None,
        initial_window_id: codex_protocol::ContextWindowId::new_uuid_v7(),
        runtime_workspace_roots: None,
        metadata: ThreadPersistenceMetadata {
            cwd: Some(std::path::PathBuf::from("workspaces/thread-test")),
            model_provider: "kogwistar-test-provider".to_owned(),
            memory_mode: ThreadMemoryMode::Enabled,
        },
    }
}
