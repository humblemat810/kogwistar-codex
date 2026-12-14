//! Kogwistar-backed implementations of storage traits defined by OpenAI Codex.
//!
//! The Codex crates are the interface authority. This crate contains no
//! parallel trait definitions and no Python compatibility layer.

mod agent_graph_store;
mod attachment_store;
mod history_mcp;
mod history_memory;
mod queue_store;
mod store;
mod thread_store;

pub use agent_graph_store::KogwistarAgentGraphStore;
pub use attachment_store::KogwistarAttachmentStore;
pub use history_mcp::KogwistarHistoryMcpServer;
pub use history_memory::{
    HistoryEdge, HistoryEmbedder, HistoryEvidence, HistoryMemoryError, HistorySearchResult,
    KogwistarHistoryMemory, LexicalEmbedder, OpenAiCompatibleEmbedder,
};
pub use queue_store::KogwistarQueueStore;
pub use thread_store::KogwistarThreadStore;
