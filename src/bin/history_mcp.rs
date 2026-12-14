use std::sync::Arc;

use codex_protocol::ThreadId;
use codex_protocol::models::{BaseInstructions, ContentItem, ResponseItem};
use codex_protocol::protocol::{SessionSource, ThreadHistoryMode, ThreadMemoryMode};
use codex_rollout::{ResponseItemEnvelope, RolloutItem};
use codex_thread_store::{
    AppendThreadItemsParams, CreateThreadParams, ThreadPersistenceMetadata, ThreadStore,
};
use kogwistar_codex::{
    HistoryEmbedder, KogwistarHistoryMcpServer, KogwistarHistoryMemory, KogwistarThreadStore,
    LexicalEmbedder, OpenAiCompatibleEmbedder,
};
use kogwistar_store_memory::InMemoryStore;
use rmcp::ServiceExt as _;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let backend = Arc::new(InMemoryStore::default());
    let thread_id = std::env::var("KOGWISTAR_CODEX_MEMORY_THREAD_ID")
        .ok()
        .map(|value| ThreadId::from_string(&value))
        .transpose()?
        .unwrap_or_else(|| ThreadId::from_u128(200));
    seed_history(backend.clone(), thread_id).await?;
    if std::env::var("KOGWISTAR_CODEX_EMBEDDING_BASE_URL").is_ok() {
        serve(backend, thread_id, OpenAiCompatibleEmbedder::from_env()?).await
    } else {
        serve(backend, thread_id, LexicalEmbedder::default()).await
    }
}

async fn serve<E: HistoryEmbedder + 'static>(
    backend: Arc<InMemoryStore>,
    thread_id: ThreadId,
    embedder: E,
) -> Result<(), Box<dyn std::error::Error>> {
    let memory = Arc::new(KogwistarHistoryMemory::new(
        backend,
        "live-codex-memory",
        Arc::new(embedder),
    ));
    memory.index_thread(thread_id).await?;
    let server = KogwistarHistoryMcpServer::new(memory);
    let running = server
        .serve((tokio::io::stdin(), tokio::io::stdout()))
        .await?;
    running.waiting().await?;
    Ok(())
}

fn seed_history(
    backend: Arc<InMemoryStore>,
    thread_id: ThreadId,
) -> impl Future<Output = Result<(), Box<dyn std::error::Error>>> {
    let fact = std::env::var("KOGWISTAR_CODEX_MEMORY_FACT")
        .unwrap_or_else(|_| "The archive token for Project Zephyr is KX-417-OMEGA.".to_owned());
    async move {
        let threads = KogwistarThreadStore::new(backend, "live-codex-memory");
        let created = CreateThreadParams {
            creator_user_id: None,
            creator_account_id: None,
            session_id: thread_id.into(),
            thread_id,
            extra_config: None,
            forked_from_id: Some(ThreadId::from_u128(202)),
            attached_thread: false,
            parent_thread_id: Some(ThreadId::from_u128(201)),
            source: SessionSource::Exec,
            thread_source: None,
            originator: "kogwistar-live-memory".to_owned(),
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
                cwd: None,
                model_provider: "live-codex-memory".to_owned(),
                memory_mode: ThreadMemoryMode::Enabled,
            },
        };
        threads.create_thread(created).await?;
        threads
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![RolloutItem::ResponseItem(ResponseItemEnvelope {
                    item: ResponseItem::Message {
                        status: None,
                        encrypted_content: None,
                        id: None,
                        role: "user".to_owned(),
                        content: vec![ContentItem::InputText { text: fact }],
                        phase: None,
                        internal_chat_message_metadata_passthrough: None,
                    },
                    metadata: None,
                })],
            })
            .await?;
        Ok(())
    }
}
