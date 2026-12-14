mod common;

use async_trait::async_trait;
use codex_protocol::models::{ContentItem, ResponseItem};
use codex_rollout::{ResponseItemEnvelope, RolloutItem};
use codex_thread_store::{AppendThreadItemsParams, ThreadStore};
use kogwistar_codex::{
    HistoryEmbedder, HistoryMemoryError, KogwistarHistoryMcpServer, KogwistarHistoryMemory,
    KogwistarThreadStore,
};
use rmcp::ServiceExt as _;
use rmcp::model::CallToolRequestParams;

use common::{backend, create_thread_params, thread_id};

struct KeywordEmbedder;

#[async_trait]
impl HistoryEmbedder for KeywordEmbedder {
    async fn embed(&self, text: &str) -> Result<Vec<f32>, HistoryMemoryError> {
        if text.contains("Reykjavik") || text.contains("capital of Iceland") {
            Ok(vec![1.0, 0.0, 0.0])
        } else if text.contains("quantum") {
            Ok(vec![0.0, 0.0, 1.0])
        } else {
            Ok(vec![0.0, 1.0, 0.0])
        }
    }
}

#[tokio::test]
async fn semantic_search_returns_canonical_document_and_related_edges() {
    let backend = backend();
    let thread = thread_id(200);
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    let mut created = create_thread_params(thread);
    created.parent_thread_id = Some(thread_id(201));
    created.forked_from_id = Some(thread_id(202));
    threads.create_thread(created).await.unwrap();
    threads
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![
                message("The capital of Iceland is Reykjavik."),
                message("The capital of France is Paris."),
            ],
        })
        .await
        .unwrap();
    let memory =
        KogwistarHistoryMemory::new(backend, "workspace-a", std::sync::Arc::new(KeywordEmbedder));

    assert_eq!(memory.index_thread(thread).await.unwrap(), 2);
    let result = memory
        .search(
            "What is the capital of Iceland?",
            Some(thread),
            5,
            Some(0.5),
        )
        .await
        .unwrap();
    assert_eq!(result.evidence.len(), 1);
    assert!(result.evidence[0].document.contains("Reykjavik"));
    assert!(result.evidence[0].node_id.contains(&thread.to_string()));
    assert_eq!(result.edges.len(), 2);
}

#[tokio::test]
async fn unrelated_queries_and_other_workspaces_return_no_evidence() {
    let backend = backend();
    let thread = thread_id(210);
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    threads
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    threads
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![message("The capital of Iceland is Reykjavik.")],
        })
        .await
        .unwrap();
    let memory = KogwistarHistoryMemory::new(
        backend.clone(),
        "workspace-a",
        std::sync::Arc::new(KeywordEmbedder),
    );
    memory.index_thread(thread).await.unwrap();

    let unrelated = memory
        .search("quantum", Some(thread), 5, Some(0.5))
        .await
        .unwrap();
    assert!(unrelated.evidence.is_empty());
    assert!(unrelated.edges.is_empty());

    let other_workspace =
        KogwistarHistoryMemory::new(backend, "workspace-b", std::sync::Arc::new(KeywordEmbedder));
    let isolated = other_workspace
        .search(
            "What is the capital of Iceland?",
            Some(thread),
            5,
            Some(0.5),
        )
        .await
        .unwrap();
    assert!(isolated.evidence.is_empty());
}

fn message(text: &str) -> RolloutItem {
    RolloutItem::ResponseItem(ResponseItemEnvelope {
        item: ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: None,
            role: "user".to_owned(),
            content: vec![ContentItem::InputText {
                text: text.to_owned(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        },
        metadata: None,
    })
}

#[tokio::test]
async fn mcp_lists_and_calls_the_same_semantic_history_path() {
    let backend = backend();
    let thread = thread_id(220);
    let threads = KogwistarThreadStore::new(backend.clone(), "workspace-a");
    threads
        .create_thread(create_thread_params(thread))
        .await
        .unwrap();
    threads
        .append_items(AppendThreadItemsParams {
            thread_id: thread,
            items: vec![message("The capital of Iceland is Reykjavik.")],
        })
        .await
        .unwrap();
    let memory =
        KogwistarHistoryMemory::new(backend, "workspace-a", std::sync::Arc::new(KeywordEmbedder));
    memory.index_thread(thread).await.unwrap();
    let server = KogwistarHistoryMcpServer::new(std::sync::Arc::new(memory));
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let server_task = tokio::spawn(async move { server.serve(server_io).await });
    let client = ().serve(client_io).await.unwrap();

    let tools = client.list_tools(None).await.unwrap();
    assert_eq!(tools.tools.len(), 1);
    assert_eq!(tools.tools[0].name, "search_codex_history");
    let mut arguments = rmcp::model::JsonObject::new();
    arguments.insert("query".to_owned(), "What is the capital of Iceland?".into());
    arguments.insert("thread_id".to_owned(), thread.to_string().into());
    arguments.insert("minimum_score".to_owned(), 0.5.into());
    let response = client
        .call_tool(CallToolRequestParams::new("search_codex_history").with_arguments(arguments))
        .await
        .unwrap();
    let structured = response.structured_content.unwrap();
    assert_eq!(structured["evidence"].as_array().unwrap().len(), 1);
    assert!(
        structured["evidence"][0]["document"]
            .as_str()
            .unwrap()
            .contains("Reykjavik")
    );

    client.cancel().await.unwrap();
    server_task.await.unwrap().unwrap();
}
