//! Short-lived opaque credentials.

use crate::security::{Capability, CapabilityKey, Delegation, Principal, PrincipalKind};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration as StdDuration;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CredentialRecord {
    pub credential_id: String,
    pub principal_id: String,
    pub principal_kind: PrincipalKind,
    pub delegation_id: String,
    pub capabilities: std::collections::BTreeSet<CapabilityKey>,
    pub expires_at: DateTime<Utc>,
}

pub trait CredentialStore: Send + Sync {
    fn put(&self, token_digest: &str, record: CredentialRecord) -> Result<(), crate::AgentError>;
    fn get(&self, token_digest: &str) -> Option<CredentialRecord>;
    fn revoke(&self, credential_id: &str) -> Result<(), crate::AgentError>;
    fn is_revoked(&self, credential_id: &str) -> bool;
}

#[derive(Default)]
struct MemoryCredentialState {
    credentials: BTreeMap<String, CredentialRecord>,
    revoked: std::collections::BTreeSet<String>,
}

#[derive(Default)]
pub struct MemoryCredentialStore {
    state: Mutex<MemoryCredentialState>,
}

impl MemoryCredentialStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl CredentialStore for MemoryCredentialStore {
    fn put(&self, token_digest: &str, record: CredentialRecord) -> Result<(), crate::AgentError> {
        self.state
            .lock()
            .unwrap()
            .credentials
            .insert(token_digest.to_owned(), record);
        Ok(())
    }

    fn get(&self, token_digest: &str) -> Option<CredentialRecord> {
        self.state
            .lock()
            .unwrap()
            .credentials
            .get(token_digest)
            .cloned()
    }

    fn revoke(&self, credential_id: &str) -> Result<(), crate::AgentError> {
        self.state
            .lock()
            .unwrap()
            .revoked
            .insert(credential_id.to_owned());
        Ok(())
    }

    fn is_revoked(&self, credential_id: &str) -> bool {
        self.state.lock().unwrap().revoked.contains(credential_id)
    }
}

#[cfg(feature = "sqlite")]
pub struct SQLiteCredentialStore {
    path: PathBuf,
}

#[cfg(feature = "sqlite")]
impl SQLiteCredentialStore {
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, crate::AgentError> {
        let path = path.into();
        let connection = crate::storage::open_sqlite(&path)?;
        crate::storage::ensure_schema_version(
            &connection,
            "credentials",
            crate::storage::SCHEMA_VERSION,
        )?;
        connection.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS credentials (
                token_digest TEXT PRIMARY KEY,
                credential_id TEXT NOT NULL,
                principal_id TEXT NOT NULL,
                principal_kind TEXT NOT NULL,
                delegation_id TEXT NOT NULL,
                capabilities_json TEXT NOT NULL,
                expires_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS revoked_credentials (
                credential_id TEXT PRIMARY KEY
            );
            "#,
        )?;
        drop(connection);
        crate::storage::restrict_local_file(&path);
        Ok(Self { path })
    }

    fn connect(&self) -> Result<rusqlite::Connection, crate::AgentError> {
        crate::storage::open_sqlite(&self.path)
    }
}

#[cfg(feature = "sqlite")]
impl CredentialStore for SQLiteCredentialStore {
    fn put(&self, token_digest: &str, record: CredentialRecord) -> Result<(), crate::AgentError> {
        let capabilities = serde_json::to_string(&record.capabilities)?;
        let connection = self.connect()?;
        connection.execute(
            "INSERT OR REPLACE INTO credentials (token_digest, credential_id, principal_id, principal_kind, delegation_id, capabilities_json, expires_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params![
                token_digest,
                record.credential_id,
                record.principal_id,
                principal_kind_plain(record.principal_kind),
                record.delegation_id,
                capabilities,
                record.expires_at.to_rfc3339()
            ],
        )?;
        Ok(())
    }

    fn get(&self, token_digest: &str) -> Option<CredentialRecord> {
        let connection = self.connect().ok()?;
        connection
            .query_row(
                "SELECT credential_id, principal_id, principal_kind, delegation_id, capabilities_json, expires_at FROM credentials WHERE token_digest = ?1",
                [token_digest],
                |row| {
                    let principal_kind: String = row.get(2)?;
                    let capabilities_json: String = row.get(4)?;
                    let expires_at: String = row.get(5)?;
                    Ok(CredentialRecord {
                        credential_id: row.get(0)?,
                        principal_id: row.get(1)?,
                        principal_kind: principal_kind_from_plain(&principal_kind),
                        delegation_id: row.get(3)?,
                        capabilities: capabilities_from_json(&capabilities_json)
                            .ok_or(rusqlite::Error::InvalidQuery)?,
                        expires_at: DateTime::parse_from_rfc3339(&expires_at).expect("deserialize credential expiry").with_timezone(&Utc),
                    })
                },
            )
            .ok()
    }

    fn revoke(&self, credential_id: &str) -> Result<(), crate::AgentError> {
        let connection = self.connect()?;
        connection.execute(
            "INSERT OR IGNORE INTO revoked_credentials (credential_id) VALUES (?1)",
            [credential_id],
        )?;
        Ok(())
    }

    fn is_revoked(&self, credential_id: &str) -> bool {
        let Ok(connection) = self.connect() else {
            return false;
        };
        connection
            .query_row(
                "SELECT 1 FROM revoked_credentials WHERE credential_id = ?1 LIMIT 1",
                [credential_id],
                |row| row.get::<_, i64>(0),
            )
            .map(|_| true)
            .unwrap_or(false)
    }
}

fn principal_kind_plain(value: crate::security::PrincipalKind) -> String {
    match value {
        crate::security::PrincipalKind::User => "user".to_owned(),
        crate::security::PrincipalKind::Agent => "agent".to_owned(),
        crate::security::PrincipalKind::Tool => "tool".to_owned(),
        crate::security::PrincipalKind::Service => "service".to_owned(),
    }
}

fn principal_kind_from_plain(value: &str) -> PrincipalKind {
    match value {
        "user" => PrincipalKind::User,
        "agent" => PrincipalKind::Agent,
        "tool" => PrincipalKind::Tool,
        "service" => PrincipalKind::Service,
        "Agent" => PrincipalKind::Agent,
        "Tool" => PrincipalKind::Tool,
        "Service" => PrincipalKind::Service,
        _ => PrincipalKind::User,
    }
}

fn capabilities_from_json_inner(
    payload: &str,
) -> Result<std::collections::BTreeSet<crate::security::CapabilityKey>, crate::AgentError> {
    let values: serde_json::Value = serde_json::from_str(payload)
        .map_err(|error| crate::AgentError::InvalidRequest(error.to_string()))?;
    let mut capabilities = std::collections::BTreeSet::new();
    let Some(items) = values.as_array() else {
        return Err(crate::AgentError::InvalidRequest(
            "credential capabilities must be an array".to_owned(),
        ));
    };
    for item in items {
        if let Some(parts) = item.as_array() {
            let Some(name) = parts.first().and_then(serde_json::Value::as_str) else {
                return Err(crate::AgentError::InvalidRequest(
                    "credential capability name is invalid".to_owned(),
                ));
            };
            let Some(resource) = parts.get(1).and_then(serde_json::Value::as_str) else {
                return Err(crate::AgentError::InvalidRequest(
                    "credential capability resource is invalid".to_owned(),
                ));
            };
            let Some(operation) = parts.get(2).and_then(serde_json::Value::as_str) else {
                return Err(crate::AgentError::InvalidRequest(
                    "credential capability operation is invalid".to_owned(),
                ));
            };
            let operation = match operation {
                "read" => crate::security::Operation::Read,
                "write" => crate::security::Operation::Write,
                "delegate" => crate::security::Operation::Delegate,
                "execute" => crate::security::Operation::Execute,
                _ => {
                    return Err(crate::AgentError::InvalidRequest(
                        "credential capability operation is invalid".to_owned(),
                    ))
                }
            };
            capabilities.insert(Capability::new(name, resource, operation)?.key());
            continue;
        }
        let Some(name) = item.get("name").and_then(serde_json::Value::as_str) else {
            return Err(crate::AgentError::InvalidRequest(
                "credential capability name is invalid".to_owned(),
            ));
        };
        let Some(resource) = item.get("resource").and_then(serde_json::Value::as_str) else {
            return Err(crate::AgentError::InvalidRequest(
                "credential capability resource is invalid".to_owned(),
            ));
        };
        let operation = item
            .get("operation")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        let operation = match operation {
            "read" => crate::security::Operation::Read,
            "write" => crate::security::Operation::Write,
            "delegate" => crate::security::Operation::Delegate,
            "execute" => crate::security::Operation::Execute,
            _ => {
                return Err(crate::AgentError::InvalidRequest(
                    "credential capability operation is invalid".to_owned(),
                ))
            }
        };
        capabilities.insert(Capability::new(name, resource, operation)?.key());
    }
    Ok(capabilities)
}

fn capabilities_from_json(
    payload: &str,
) -> Option<std::collections::BTreeSet<crate::security::CapabilityKey>> {
    capabilities_from_json_inner(payload).ok()
}

pub trait DelegationAuthority: Send + Sync {
    fn validate_delegation(&self, delegation: &Delegation) -> bool;
    fn validate_credential_scope(
        &self,
        delegation_id: &str,
        principal: &Principal,
        capabilities: std::collections::BTreeSet<Capability>,
    ) -> bool;
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ScopedCredential {
    pub credential_id: String,
    pub principal: Principal,
    pub delegation_id: String,
    pub capabilities: std::collections::BTreeSet<Capability>,
    pub expires_at: DateTime<Utc>,
    pub token: String,
}

impl ScopedCredential {
    pub fn environment(&self, variable: &str) -> Result<(String, String), crate::AgentError> {
        let variable = variable.trim();
        if variable.is_empty() || variable.contains('=') || variable.contains('\0') {
            return Err(crate::AgentError::InvalidRequest(
                "invalid credential environment variable".to_owned(),
            ));
        }
        Ok((variable.to_owned(), self.token.clone()))
    }
}

pub struct CredentialIssuer {
    max_lifetime: StdDuration,
    store: std::sync::Arc<dyn CredentialStore>,
    authority: Option<std::sync::Arc<dyn DelegationAuthority>>,
}

impl CredentialIssuer {
    pub fn new(
        max_lifetime: StdDuration,
        store: std::sync::Arc<dyn CredentialStore>,
        authority: Option<std::sync::Arc<dyn DelegationAuthority>>,
    ) -> Result<Self, crate::AgentError> {
        if max_lifetime.is_zero() {
            return Err(crate::AgentError::InvalidRequest(
                "max_lifetime must be positive".to_owned(),
            ));
        }
        Ok(Self {
            max_lifetime,
            store,
            authority,
        })
    }

    pub fn issue(
        &self,
        principal: Principal,
        delegation: Delegation,
        capabilities: std::collections::BTreeSet<Capability>,
        lifetime: Option<StdDuration>,
    ) -> Result<ScopedCredential, crate::AgentError> {
        let Some(authority) = self.authority.as_ref() else {
            return Err(crate::AgentError::InvalidRequest(
                "a registered delegation authority is required to issue credentials".to_owned(),
            ));
        };
        if !authority.validate_delegation(&delegation) {
            return Err(crate::AgentError::Denied(
                "delegation is not registered or is inactive".to_owned(),
            ));
        }
        if delegation.delegate != principal {
            return Err(crate::AgentError::InvalidRequest(
                "credential principal does not match delegation".to_owned(),
            ));
        }
        if !capabilities
            .iter()
            .all(|capability| delegation.capabilities.contains(capability))
        {
            return Err(crate::AgentError::InvalidRequest(
                "credential scope exceeds delegation".to_owned(),
            ));
        }
        let max_lifetime = chrono::Duration::from_std(self.max_lifetime)
            .map_err(|error| crate::AgentError::InvalidRequest(error.to_string()))?;
        let requested_lifetime = match lifetime {
            Some(value) => Duration::from_std(value)
                .map_err(|error| crate::AgentError::InvalidRequest(error.to_string()))?,
            None => max_lifetime,
        };
        if requested_lifetime <= Duration::zero() || requested_lifetime > max_lifetime {
            return Err(crate::AgentError::InvalidRequest(
                "credential lifetime exceeds issuer policy".to_owned(),
            ));
        }
        let now = Utc::now();
        if let Some(expiry) = delegation.expires_at {
            let remaining = expiry - now;
            if remaining <= Duration::zero() || requested_lifetime > remaining {
                return Err(crate::AgentError::InvalidRequest(
                    "credential lifetime exceeds delegation expiry".to_owned(),
                ));
            }
        }
        let credential = ScopedCredential {
            credential_id: uuid::Uuid::new_v4().simple().to_string(),
            principal,
            delegation_id: delegation.delegation_id,
            capabilities,
            expires_at: now + requested_lifetime,
            token: uuid::Uuid::new_v4().simple().to_string(),
        };
        self.store.put(
            &Self::digest(&credential.token),
            CredentialRecord {
                credential_id: credential.credential_id.clone(),
                principal_id: credential.principal.principal_id.clone(),
                principal_kind: credential.principal.kind,
                delegation_id: credential.delegation_id.clone(),
                capabilities: credential
                    .capabilities
                    .iter()
                    .map(Capability::key)
                    .collect(),
                expires_at: credential.expires_at,
            },
        )?;
        Ok(credential)
    }

    pub fn digest(token: &str) -> String {
        let mut digest = Sha256::new();
        digest.update(token.as_bytes());
        format!("{:x}", digest.finalize())
    }

    pub fn validate(&self, token: &str, principal: &Principal, capability: &Capability) -> bool {
        let Some(record) = self.store.get(&Self::digest(token)) else {
            return false;
        };
        let Some(authority) = self.authority.as_ref() else {
            return false;
        };
        if self.store.is_revoked(&record.credential_id) {
            return false;
        }
        if record.principal_id != principal.principal_id
            || record.principal_kind != principal.kind
            || record.expires_at <= Utc::now()
        {
            return false;
        }
        if !record.capabilities.contains(&capability.key()) {
            return false;
        }
        let capabilities = record
            .capabilities
            .iter()
            .map(|key| {
                Capability::new(&key.name, &key.resource, key.operation).expect("capability")
            })
            .collect();
        authority.validate_credential_scope(&record.delegation_id, principal, capabilities)
    }

    pub fn revoke(&self, credential: &ScopedCredential) -> Result<(), crate::AgentError> {
        self.store.revoke(&credential.credential_id)
    }

    pub fn authority(&self) -> Option<std::sync::Arc<dyn DelegationAuthority>> {
        self.authority.clone()
    }
}
