use std::time::Duration;

use kogwistar_codex::{HistoryEmbedder, OpenAiCompatibleEmbedder};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn mock_embedding_server(
    status: &str,
    body: &'static str,
    delay: Duration,
) -> (
    String,
    tokio::sync::oneshot::Receiver<String>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let status = status.to_owned();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = vec![0; 16 * 1024];
        let count = stream.read(&mut buffer).await.unwrap();
        let request = String::from_utf8_lossy(&buffer[..count]).to_string();
        let _ = sender.send(request);
        tokio::time::sleep(delay).await;
        let response = format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes()).await;
        let _ = stream.shutdown().await;
    });
    (format!("http://{address}/v1"), receiver, task)
}

#[tokio::test]
async fn openai_embedder_posts_authenticated_request_and_parses_vector() {
    let (base_url, request, server) = mock_embedding_server(
        "200 OK",
        r#"{"data":[{"embedding":[0.25,-0.5,1.0]}]}"#,
        Duration::ZERO,
    )
    .await;
    let embedder = OpenAiCompatibleEmbedder::with_timeout(
        &base_url,
        "secret-test",
        "embedding-test",
        Duration::from_secs(1),
    )
    .unwrap();
    let vector = embedder.embed("bounded evidence").await.unwrap();
    assert_eq!(vector, vec![0.25, -0.5, 1.0]);
    let request = request.await.unwrap();
    assert!(request.starts_with("POST /v1/embeddings HTTP/1.1"));
    assert!(request.contains("authorization: Bearer secret-test"));
    assert!(request.contains(r#""model":"embedding-test""#));
    assert!(request.contains(r#""input":"bounded evidence""#));
    server.await.unwrap();
}

#[tokio::test]
async fn openai_embedder_rejects_http_empty_non_numeric_and_timeout_failures() {
    let (base_url, _, server) =
        mock_embedding_server("500 Internal Server Error", "{}", Duration::ZERO).await;
    let embedder = OpenAiCompatibleEmbedder::with_timeout(
        &base_url,
        "secret-test",
        "embedding-test",
        Duration::from_secs(1),
    )
    .unwrap();
    assert!(embedder.embed("x").await.is_err());
    server.await.unwrap();

    let (base_url, _, server) =
        mock_embedding_server("200 OK", r#"{"data":[{"embedding":[]}]}"#, Duration::ZERO).await;
    let embedder = OpenAiCompatibleEmbedder::with_timeout(
        &base_url,
        "secret-test",
        "embedding-test",
        Duration::from_secs(1),
    )
    .unwrap();
    assert!(embedder.embed("x").await.is_err());
    server.await.unwrap();

    let (base_url, _, server) = mock_embedding_server(
        "200 OK",
        r#"{"data":[{"embedding":[0.1,"bad"]}]}"#,
        Duration::ZERO,
    )
    .await;
    let embedder = OpenAiCompatibleEmbedder::with_timeout(
        &base_url,
        "secret-test",
        "embedding-test",
        Duration::from_secs(1),
    )
    .unwrap();
    assert!(embedder.embed("x").await.is_err());
    server.await.unwrap();

    let (base_url, _, server) = mock_embedding_server(
        "200 OK",
        r#"{"data":[{"embedding":[0.1]}]}"#,
        Duration::from_millis(100),
    )
    .await;
    let embedder = OpenAiCompatibleEmbedder::with_timeout(
        &base_url,
        "secret-test",
        "embedding-test",
        Duration::from_millis(5),
    )
    .unwrap();
    assert!(embedder.embed("x").await.is_err());
    server.await.unwrap();
}
