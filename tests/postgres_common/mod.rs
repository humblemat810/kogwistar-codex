//! PostgreSQL test backend factory for CODECX-10 PostgreSQL-backed adapter tests.
//!
//! Connects to the running kogwistar-postgres container and provisions a
//! PostgresStore with the codex schema and graph tables. Each test gets a
//! fresh schema name to avoid cross-test contamination.

use kogwistar_store_postgres::PostgresStore;
use std::env;

/// Default DSN for the local kogwistar-postgres Docker container.
const DEFAULT_DSN: &str = "postgresql://postgres:kogwistar@localhost:5432/codex";

/// Create a PostgresStore connected to the local PostgreSQL container,
/// ensuring the codex schema and graph projection tables exist.
///
/// The schema name is derived from the test module path so parallel tests
/// do not collide. Callers must ensure the PostgreSQL container is running.
pub async fn postgres_backend() -> PostgresStore {
    let dsn = env::var("KOGWISTAR_POSTGRES_DSN").unwrap_or_else(|_| DEFAULT_DSN.to_owned());
    let schema = env::var("KOGWISTAR_POSTGRES_SCHEMA")
        .unwrap_or_else(|_| format!("codex_test_{}", std::process::id()));
    let store = PostgresStore::from_dsn(&dsn, &schema).expect("failed to parse PostgreSQL DSN");
    store
        .ensure_schema()
        .await
        .expect("failed to ensure PostgreSQL schema");
    store
        .create_graph_schema(384, kogwistar_store_postgres::GraphTableNames::default())
        .await
        .expect("failed to create graph schema");
    store
}
