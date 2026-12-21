//! Audit boundaries. Only domain receipts are represented here.

use crate::security::ProvenanceEvent;
#[cfg(feature = "sqlite")]
use rusqlite::Connection;
#[cfg(feature = "sqlite")]
use rusqlite::OptionalExtension;
#[cfg(feature = "sqlite")]
use rusqlite::TransactionBehavior;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;

pub trait AuditSink: Send + Sync {
    fn append(&self, event: ProvenanceEvent) -> Result<(), crate::AgentError>;
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct AuditOutboxCursor {
    pub after_sequence: i64,
}

impl AuditOutboxCursor {
    pub fn new(after_sequence: i64) -> Result<Self, crate::AgentError> {
        if after_sequence < 0 {
            return Err(crate::AgentError::InvalidRequest(
                "after_sequence must be non-negative".to_owned(),
            ));
        }
        Ok(Self { after_sequence })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AuditOutboxItem {
    pub sequence: i64,
    pub event_id: String,
    pub event_json: String,
    pub event_digest: String,
    pub previous_digest: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AuditOutboxBatch {
    pub items: Vec<AuditOutboxItem>,
    pub next_cursor: AuditOutboxCursor,
}

pub struct JsonlAuditSink {
    path: PathBuf,
    lock: Mutex<()>,
}

impl JsonlAuditSink {
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, crate::AgentError> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        Ok(Self {
            path,
            lock: Mutex::new(()),
        })
    }
}

impl AuditSink for JsonlAuditSink {
    fn append(&self, event: ProvenanceEvent) -> Result<(), crate::AgentError> {
        let _guard = self.lock.lock().unwrap();
        let line = serde_json::to_string(&event)?;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        writeln!(file, "{line}")?;
        file.sync_all()?;
        Ok(())
    }
}

#[cfg(feature = "sqlite")]
pub struct SQLiteAuditSink {
    path: PathBuf,
    lock: Mutex<()>,
}

#[cfg(feature = "sqlite")]
impl SQLiteAuditSink {
    const SCHEMA_VERSION: i64 = 2;

    pub fn new(path: impl Into<PathBuf>) -> Result<Self, crate::AgentError> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        {
            let connection = Connection::open(&path)?;
            connection.busy_timeout(std::time::Duration::from_secs(30))?;
            connection.pragma_update(None, "journal_mode", "WAL")?;
            connection.pragma_update(None, "synchronous", "FULL")?;
            Self::ensure_schema(&connection)?;
        }
        crate::storage::restrict_local_file(&path);
        Ok(Self {
            path,
            lock: Mutex::new(()),
        })
    }

    fn ensure_schema(connection: &Connection) -> Result<(), crate::AgentError> {
        connection.execute(
            "CREATE TABLE IF NOT EXISTS kogwistar_agent_schema (store_name TEXT PRIMARY KEY, schema_version INTEGER NOT NULL)",
            [],
        )?;
        connection.execute(
            "INSERT INTO kogwistar_agent_schema (store_name, schema_version) VALUES (?1, ?2) ON CONFLICT(store_name) DO NOTHING",
            rusqlite::params!["audit", Self::SCHEMA_VERSION],
        )?;
        let version: i64 = connection.query_row(
            "SELECT schema_version FROM kogwistar_agent_schema WHERE store_name = ?1",
            ["audit"],
            |row| row.get(0),
        )?;
        if version == 1 {
            connection.execute(
                "UPDATE kogwistar_agent_schema SET schema_version = ?1 WHERE store_name = 'audit'",
                [Self::SCHEMA_VERSION],
            )?;
        } else if version != Self::SCHEMA_VERSION {
            return Err(crate::AgentError::InvalidRequest(format!(
                "unsupported audit schema version {version}; expected {}",
                Self::SCHEMA_VERSION
            )));
        }
        connection.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS audit_events (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL,
                event_json TEXT NOT NULL,
                event_digest TEXT NOT NULL,
                previous_digest TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS audit_outbox (
                sequence INTEGER PRIMARY KEY,
                event_digest TEXT NOT NULL,
                acknowledged INTEGER NOT NULL DEFAULT 0,
                FOREIGN KEY(sequence) REFERENCES audit_events(sequence)
            );
            INSERT OR IGNORE INTO audit_outbox (sequence, event_digest)
            SELECT sequence, event_digest FROM audit_events;
            "#,
        )?;
        Ok(())
    }

    fn connect(&self) -> Result<Connection, crate::AgentError> {
        let connection = Connection::open(&self.path)?;
        connection.busy_timeout(std::time::Duration::from_secs(30))?;
        Ok(connection)
    }
}

#[cfg(feature = "sqlite")]
impl AuditSink for SQLiteAuditSink {
    fn append(&self, event: ProvenanceEvent) -> Result<(), crate::AgentError> {
        let payload = serde_json::to_string(&event)?;
        let digest = format!("{:x}", Sha256::digest(payload.as_bytes()));
        let _guard = self.lock.lock().unwrap();
        let mut connection = self.connect()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous: Option<String> = transaction
            .query_row(
                "SELECT event_digest FROM audit_events ORDER BY sequence DESC LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()?;
        transaction.execute(
            "INSERT INTO audit_events (event_id, event_json, event_digest, previous_digest) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![
                event.event_id,
                payload,
                digest,
                previous.unwrap_or_else(|| "0".repeat(64))
            ],
        )?;
        let sequence: i64 = transaction.last_insert_rowid();
        transaction.execute(
            "INSERT INTO audit_outbox (sequence, event_digest) VALUES (?1, ?2)",
            rusqlite::params![sequence, digest],
        )?;
        transaction.commit()?;
        Ok(())
    }
}

#[cfg(feature = "sqlite")]
impl SQLiteAuditSink {
    pub fn head_digest(&self) -> Result<Option<String>, crate::AgentError> {
        let connection = self.connect()?;
        let head = connection
            .query_row(
                "SELECT event_digest FROM audit_events ORDER BY sequence DESC LIMIT 1",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        Ok(head)
    }

    pub fn export_outbox(
        &self,
        cursor: Option<AuditOutboxCursor>,
        limit: usize,
    ) -> Result<AuditOutboxBatch, crate::AgentError> {
        if !(1..=10_000).contains(&limit) {
            return Err(crate::AgentError::InvalidRequest(
                "limit must be between 1 and 10000".to_owned(),
            ));
        }
        let position = cursor.unwrap_or_default();
        let connection = self.connect()?;
        let mut statement = connection.prepare(
            "SELECT e.sequence, e.event_id, e.event_json, e.event_digest, e.previous_digest FROM audit_events AS e JOIN audit_outbox AS o ON o.sequence = e.sequence WHERE e.sequence > ?1 AND o.acknowledged = 0 ORDER BY e.sequence LIMIT ?2",
        )?;
        let items = statement
            .query_map(
                rusqlite::params![position.after_sequence, limit as i64],
                |row| {
                    Ok(AuditOutboxItem {
                        sequence: row.get(0)?,
                        event_id: row.get(1)?,
                        event_json: row.get(2)?,
                        event_digest: row.get(3)?,
                        previous_digest: row.get(4)?,
                    })
                },
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let next = items
            .last()
            .map(|item| item.sequence)
            .unwrap_or(position.after_sequence);
        Ok(AuditOutboxBatch {
            items,
            next_cursor: AuditOutboxCursor {
                after_sequence: next,
            },
        })
    }

    pub fn acknowledge_outbox(&self, item: AuditOutboxItem) -> Result<bool, crate::AgentError> {
        let mut connection = self.connect()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row = transaction
            .query_row(
                "SELECT e.event_json, e.event_digest, o.acknowledged FROM audit_events AS e JOIN audit_outbox AS o ON o.sequence = e.sequence WHERE e.sequence = ?1",
                [item.sequence],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )
            .optional()?;
        let Some((event_json, stored_digest, _acknowledged)) = row else {
            transaction.rollback()?;
            return Ok(false);
        };
        if stored_digest != item.event_digest {
            transaction.rollback()?;
            return Ok(false);
        }
        if format!("{:x}", Sha256::digest(event_json.as_bytes())) != stored_digest {
            transaction.rollback()?;
            return Ok(false);
        }
        transaction.execute(
            "UPDATE audit_outbox SET acknowledged = 1 WHERE sequence = ?1 AND event_digest = ?2",
            rusqlite::params![item.sequence, item.event_digest],
        )?;
        transaction.commit()?;
        Ok(true)
    }

    pub fn verify(&self, expected_head: Option<&str>) -> Result<bool, crate::AgentError> {
        let connection = self.connect()?;
        let mut statement = connection.prepare(
            "SELECT event_json, event_digest, previous_digest FROM audit_events ORDER BY sequence",
        )?;
        let mut previous = "0".repeat(64);
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        for row in rows {
            let (event_json, event_digest, previous_digest) = row?;
            if previous_digest != previous {
                return Ok(false);
            }
            let Ok(payload) = serde_json::from_str::<serde_json::Value>(&event_json) else {
                return Ok(false);
            };
            if !payload.is_object() {
                return Ok(false);
            }
            if format!("{:x}", Sha256::digest(event_json.as_bytes())) != event_digest {
                return Ok(false);
            }
            previous = event_digest;
        }
        Ok(expected_head.is_none() || previous == expected_head.unwrap_or_default())
    }
}

#[derive(Default)]
pub struct InMemoryAuditSink {
    events: Mutex<Vec<ProvenanceEvent>>,
}

impl InMemoryAuditSink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn events(&self) -> Vec<ProvenanceEvent> {
        self.events.lock().unwrap().clone()
    }
}

impl AuditSink for InMemoryAuditSink {
    fn append(&self, event: ProvenanceEvent) -> Result<(), crate::AgentError> {
        self.events.lock().unwrap().push(event);
        Ok(())
    }
}
