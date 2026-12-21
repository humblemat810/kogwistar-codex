//! Compatibility guards for durable security-state stores.

use std::path::{Path, PathBuf};

#[cfg(feature = "sqlite")]
use rusqlite::Connection;

pub const SCHEMA_VERSION: i64 = 1;

pub fn restrict_local_file(path: impl AsRef<Path>) {
    if cfg!(not(windows)) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
        #[cfg(not(unix))]
        {
            let _ = path;
        }
    }
}

#[cfg(feature = "sqlite")]
pub fn ensure_schema_version(
    connection: &Connection,
    store_name: &str,
    version: i64,
) -> Result<(), crate::AgentError> {
    connection.execute(
        "CREATE TABLE IF NOT EXISTS kogwistar_agent_schema (
            store_name TEXT PRIMARY KEY,
            schema_version INTEGER NOT NULL
        )",
        [],
    )?;
    let existing: Option<i64> = connection
        .query_row(
            "SELECT schema_version FROM kogwistar_agent_schema WHERE store_name = ?1",
            [store_name],
            |row| row.get(0),
        )
        .map(Some)
        .or_else(|error| match error {
            rusqlite::Error::QueryReturnedNoRows => Ok(None),
            error => Err(error),
        })?;
    match existing {
        None => {
            connection.execute(
                "INSERT INTO kogwistar_agent_schema (store_name, schema_version) VALUES (?1, ?2)",
                rusqlite::params![store_name, version],
            )?;
        }
        Some(actual) if actual == version => {}
        Some(actual) => {
            return Err(crate::AgentError::InvalidRequest(format!(
                "unsupported {store_name} schema version {actual}; expected {version}"
            )));
        }
    }
    Ok(())
}

#[cfg(feature = "sqlite")]
pub fn open_sqlite(path: impl Into<PathBuf>) -> Result<Connection, crate::AgentError> {
    let path = path.into();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let connection = Connection::open(&path)?;
    connection.pragma_update(None, "foreign_keys", "ON")?;
    Ok(connection)
}
