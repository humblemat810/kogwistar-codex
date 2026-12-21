//! Durable-ready policy storage and fail-closed broker.

use crate::security::{
    AuthorizationDecision, AuthorizationRequest, Capability, CapabilityKey, Delegation, Principal,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
#[cfg(feature = "sqlite")]
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DelegationRecord {
    pub delegation_id: String,
    pub delegator_id: String,
    pub delegate_id: String,
    pub capabilities: BTreeSet<CapabilityKey>,
    pub parent_delegation_id: Option<String>,
    pub depth: u32,
    pub expires_at: Option<DateTime<Utc>>,
}

#[cfg(feature = "sqlite")]
pub struct SQLitePolicyStore {
    path: PathBuf,
}

#[cfg(feature = "sqlite")]
impl SQLitePolicyStore {
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, crate::AgentError> {
        let path = path.into();
        let connection = crate::storage::open_sqlite(&path)?;
        connection.unchecked_transaction()?.commit()?;
        Self::initialize(&connection)?;
        drop(connection);
        crate::storage::restrict_local_file(&path);
        Ok(Self { path })
    }

    fn initialize(connection: &rusqlite::Connection) -> Result<(), crate::AgentError> {
        crate::storage::ensure_schema_version(
            connection,
            "policy",
            crate::storage::SCHEMA_VERSION,
        )?;
        connection.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS capability_grants (
                principal_id TEXT NOT NULL,
                name TEXT NOT NULL,
                resource TEXT NOT NULL,
                operation TEXT NOT NULL,
                PRIMARY KEY (principal_id, name, resource, operation)
            );
            CREATE TABLE IF NOT EXISTS revoked_principals (
                principal_id TEXT PRIMARY KEY
            );
            CREATE TABLE IF NOT EXISTS revoked_delegations (
                delegation_id TEXT PRIMARY KEY
            );
            CREATE TABLE IF NOT EXISTS delegations (
                delegation_id TEXT PRIMARY KEY,
                delegator_id TEXT NOT NULL,
                delegate_id TEXT NOT NULL,
                capabilities_json TEXT NOT NULL,
                parent_delegation_id TEXT,
                depth INTEGER NOT NULL,
                expires_at TEXT
            );
            CREATE TABLE IF NOT EXISTS policy_metadata (
                key TEXT PRIMARY KEY,
                value INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO policy_metadata (key, value) VALUES ('revision', 0);
            "#,
        )?;
        Ok(())
    }

    fn connect(&self) -> Result<rusqlite::Connection, crate::AgentError> {
        crate::storage::open_sqlite(&self.path)
    }

    fn insert_single(
        &self,
        table: &str,
        column: &str,
        value: &str,
    ) -> Result<(), crate::AgentError> {
        let connection = self.connect()?;
        connection.execute(
            &format!("INSERT OR IGNORE INTO {table} ({column}) VALUES (?1)"),
            [value],
        )?;
        Ok(())
    }

    fn exists(&self, table: &str, column: &str, value: &str) -> Result<bool, crate::AgentError> {
        let connection = self.connect()?;
        let exists = connection
            .query_row(
                &format!("SELECT 1 FROM {table} WHERE {column} = ?1 LIMIT 1"),
                [value],
                |row| row.get::<_, i64>(0),
            )
            .map(|_| true)
            .or_else(|error| match error {
                rusqlite::Error::QueryReturnedNoRows => Ok(false),
                error => Err(error),
            })?;
        Ok(exists)
    }
}

#[cfg(feature = "sqlite")]
impl PolicyStore for SQLitePolicyStore {
    fn grant(&self, principal_id: &str, capabilities: BTreeSet<CapabilityKey>) {
        let connection = self.connect().expect("policy store connection");
        for key in capabilities {
            connection
                .execute(
                    "INSERT OR IGNORE INTO capability_grants (principal_id, name, resource, operation) VALUES (?1, ?2, ?3, ?4)",
                    rusqlite::params![
                        principal_id,
                        key.name,
                        key.resource,
                        operation_to_plain(key.operation)
                    ],
                )
                .expect("policy capability insert");
        }
    }

    fn revoke_principal(&self, principal_id: &str) {
        self.insert_single("revoked_principals", "principal_id", principal_id)
            .expect("policy principal revoke");
    }

    fn is_principal_revoked(&self, principal_id: &str) -> bool {
        self.exists("revoked_principals", "principal_id", principal_id)
            .expect("policy principal revoked query")
    }

    fn capabilities(&self, principal_id: &str) -> BTreeSet<CapabilityKey> {
        let connection = self.connect().expect("policy store connection");
        let mut statement = connection
            .prepare(
                "SELECT name, resource, operation FROM capability_grants WHERE principal_id = ?1",
            )
            .expect("policy capabilities query");
        let rows = statement
            .query_map([principal_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .expect("policy capabilities map");
        rows.into_iter()
            .map(|row| {
                let (name, resource, operation) = row.expect("policy capability row");
                CapabilityKey {
                    name,
                    resource,
                    operation: operation_from_plain(&operation),
                }
            })
            .collect()
    }

    fn record_delegation(&self, record: DelegationRecord) {
        let capabilities = capabilities_to_json(&record.capabilities);
        let connection = self.connect().expect("policy store connection");
        connection
            .execute(
                "INSERT OR REPLACE INTO delegations (delegation_id, delegator_id, delegate_id, capabilities_json, parent_delegation_id, depth, expires_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                rusqlite::params![
                    record.delegation_id,
                    record.delegator_id,
                    record.delegate_id,
                    capabilities,
                    record.parent_delegation_id,
                    record.depth,
                    record.expires_at.map(|expiry| expiry.to_rfc3339())
                ],
            )
            .expect("record delegation");
    }

    fn delegation(&self, delegation_id: &str) -> Option<DelegationRecord> {
        let connection = self.connect().expect("policy store connection");
        connection
            .query_row(
                "SELECT delegation_id, delegator_id, delegate_id, capabilities_json, parent_delegation_id, depth, expires_at FROM delegations WHERE delegation_id = ?1",
                [delegation_id],
                |row| {
                    let capabilities_json: String = row.get(3)?;
                    let expires_at: Option<String> = row.get(6)?;
                    Ok(DelegationRecord {
                        delegation_id: row.get(0)?,
                        delegator_id: row.get(1)?,
                        delegate_id: row.get(2)?,
                        capabilities: capabilities_from_json(&capabilities_json)
                            .ok_or(rusqlite::Error::InvalidQuery)?,
                        parent_delegation_id: row.get(4)?,
                        depth: row.get(5)?,
                        expires_at: expires_at.map(|value| DateTime::parse_from_rfc3339(&value).expect("deserialize expiry").with_timezone(&Utc)),
                    })
                },
            )
            .ok()
    }

    fn revoke_delegation(&self, delegation_id: &str) -> bool {
        if self.delegation(delegation_id).is_none() {
            return false;
        }
        self.insert_single("revoked_delegations", "delegation_id", delegation_id)
            .expect("policy delegation revoke");
        true
    }

    fn is_delegation_revoked(&self, delegation_id: &str) -> bool {
        self.exists("revoked_delegations", "delegation_id", delegation_id)
            .expect("policy delegation revoked query")
    }

    fn revision(&self) -> u64 {
        let connection = self.connect().expect("policy store connection");
        connection
            .query_row(
                "SELECT value FROM policy_metadata WHERE key = 'revision'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|value| value as u64)
            .unwrap_or(0)
    }

    fn bump_revision(&self) -> u64 {
        let connection = self.connect().expect("policy store connection");
        connection
            .execute(
                "UPDATE policy_metadata SET value = value + 1 WHERE key = 'revision'",
                [],
            )
            .expect("policy revision update");
        self.revision()
    }
}

fn operation_from_plain(value: &str) -> crate::security::Operation {
    match value {
        "read" => crate::security::Operation::Read,
        "write" => crate::security::Operation::Write,
        "execute" => crate::security::Operation::Execute,
        _ => crate::security::Operation::Delegate,
    }
}

fn operation_to_plain(operation: crate::security::Operation) -> &'static str {
    match operation {
        crate::security::Operation::Read => "read",
        crate::security::Operation::Write => "write",
        crate::security::Operation::Execute => "execute",
        crate::security::Operation::Delegate => "delegate",
    }
}

#[cfg(feature = "sqlite")]
fn capabilities_to_json(capabilities: &BTreeSet<CapabilityKey>) -> String {
    let values = capabilities
        .iter()
        .map(|capability| {
            serde_json::json!([
                capability.name,
                capability.resource,
                operation_to_plain(capability.operation),
            ])
        })
        .collect::<Vec<_>>();
    serde_json::to_string(&values).expect("serialize policy capabilities")
}

#[cfg(feature = "sqlite")]
fn capabilities_from_json(payload: &str) -> Option<BTreeSet<CapabilityKey>> {
    let values: serde_json::Value = serde_json::from_str(payload).ok()?;
    let items = values.as_array()?;
    let mut capabilities = BTreeSet::new();
    for item in items {
        let capability = if let Some(parts) = item.as_array() {
            CapabilityKey {
                name: parts.first()?.as_str()?.to_owned(),
                resource: parts.get(1)?.as_str()?.to_owned(),
                operation: operation_from_plain(parts.get(2)?.as_str()?),
            }
        } else {
            CapabilityKey {
                name: item.get("name")?.as_str()?.to_owned(),
                resource: item.get("resource")?.as_str()?.to_owned(),
                operation: operation_from_plain(item.get("operation")?.as_str()?),
            }
        };
        capabilities.insert(capability);
    }
    Some(capabilities)
}

pub trait PolicyStore: Send + Sync {
    fn grant(&self, principal_id: &str, capabilities: BTreeSet<CapabilityKey>);
    fn revoke_principal(&self, principal_id: &str);
    fn is_principal_revoked(&self, principal_id: &str) -> bool;
    fn capabilities(&self, principal_id: &str) -> BTreeSet<CapabilityKey>;
    fn record_delegation(&self, record: DelegationRecord);
    fn delegation(&self, delegation_id: &str) -> Option<DelegationRecord>;
    fn revoke_delegation(&self, delegation_id: &str) -> bool;
    fn is_delegation_revoked(&self, delegation_id: &str) -> bool;
    fn revision(&self) -> u64;
    fn bump_revision(&self) -> u64;
}

#[derive(Default)]
struct MemoryPolicyState {
    capabilities: BTreeMap<String, BTreeSet<CapabilityKey>>,
    revoked_principals: BTreeSet<String>,
    delegations: BTreeMap<String, DelegationRecord>,
    revoked_delegations: BTreeSet<String>,
    revision: u64,
}

#[derive(Default)]
pub struct MemoryPolicyStore {
    state: Mutex<MemoryPolicyState>,
}

impl MemoryPolicyStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl PolicyStore for MemoryPolicyStore {
    fn grant(&self, principal_id: &str, capabilities: BTreeSet<CapabilityKey>) {
        let mut state = self.state.lock().unwrap();
        state
            .capabilities
            .entry(principal_id.to_owned())
            .or_default()
            .extend(capabilities);
        state.revoked_principals.remove(principal_id);
    }

    fn revoke_principal(&self, principal_id: &str) {
        let mut state = self.state.lock().unwrap();
        state.revoked_principals.insert(principal_id.to_owned());
    }

    fn is_principal_revoked(&self, principal_id: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .revoked_principals
            .contains(principal_id)
    }

    fn capabilities(&self, principal_id: &str) -> BTreeSet<CapabilityKey> {
        self.state
            .lock()
            .unwrap()
            .capabilities
            .get(principal_id)
            .cloned()
            .unwrap_or_default()
    }

    fn record_delegation(&self, record: DelegationRecord) {
        let mut state = self.state.lock().unwrap();
        let delegation_id = record.delegation_id.clone();
        state
            .delegations
            .insert(record.delegation_id.clone(), record);
        state.revoked_delegations.remove(&delegation_id);
    }

    fn delegation(&self, delegation_id: &str) -> Option<DelegationRecord> {
        self.state
            .lock()
            .unwrap()
            .delegations
            .get(delegation_id)
            .cloned()
    }

    fn revoke_delegation(&self, delegation_id: &str) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.delegations.contains_key(delegation_id) {
            state.revoked_delegations.insert(delegation_id.to_owned());
            true
        } else {
            false
        }
    }

    fn is_delegation_revoked(&self, delegation_id: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .revoked_delegations
            .contains(delegation_id)
    }

    fn revision(&self) -> u64 {
        self.state.lock().unwrap().revision
    }

    fn bump_revision(&self) -> u64 {
        let mut state = self.state.lock().unwrap();
        state.revision += 1;
        state.revision
    }
}

#[derive(Clone)]
pub struct PolicyBroker {
    policy_revision: String,
    max_delegation_depth: u32,
    store: Arc<dyn PolicyStore>,
}

impl PolicyBroker {
    pub fn new(
        policy_revision: &str,
        max_delegation_depth: u32,
        store: Arc<dyn PolicyStore>,
    ) -> Result<Self, crate::AgentError> {
        if max_delegation_depth == 0 {
            return Err(crate::AgentError::InvalidRequest(
                "max_delegation_depth must be positive".to_owned(),
            ));
        }
        Ok(Self {
            policy_revision: crate::security::required(policy_revision, "policy_revision")?,
            max_delegation_depth,
            store,
        })
    }

    pub fn policy_revision(&self) -> String {
        let revision_epoch = self.store.revision();
        if revision_epoch == 0 {
            self.policy_revision.clone()
        } else {
            format!("{}:{}", self.policy_revision, revision_epoch)
        }
    }

    pub fn grant(&self, principal: &Principal, capabilities: &[Capability]) {
        let capabilities = capabilities.iter().map(Capability::key).collect();
        self.store.grant(&principal.principal_id, capabilities);
        self.store.bump_revision();
    }

    pub fn revoke_principal(&self, principal_id: &str) {
        self.store.revoke_principal(principal_id);
        self.store.bump_revision();
    }

    pub fn revoke_delegation(&self, delegation: &Delegation) {
        self.store.revoke_delegation(&delegation.delegation_id);
        self.store.bump_revision();
    }

    pub fn create_delegation(
        &self,
        delegator: Principal,
        delegate: Principal,
        requested: BTreeSet<Capability>,
        parent_delegation: Option<&Delegation>,
        expires_at: Option<DateTime<Utc>>,
    ) -> Result<Delegation, crate::AgentError> {
        if delegator == delegate {
            return Err(crate::AgentError::InvalidRequest(
                "delegator and delegate must differ".to_owned(),
            ));
        }
        if self.store.is_principal_revoked(&delegator.principal_id) {
            return Err(crate::AgentError::Denied(
                "revoked delegator cannot delegate".to_owned(),
            ));
        }
        let (parent_keys, depth, parent_id) = match parent_delegation {
            Some(parent) => {
                let record = self
                    .store
                    .delegation(&parent.delegation_id)
                    .ok_or_else(|| {
                        crate::AgentError::InvalidRequest(
                            "parent delegation is not registered".to_owned(),
                        )
                    })?;
                if !self.delegation_matches(&record, parent)
                    || !self.delegation_chain_active(&record, Utc::now())
                {
                    return Err(crate::AgentError::Denied(
                        "inactive parent delegation cannot delegate".to_owned(),
                    ));
                }
                (
                    record.capabilities.clone(),
                    parent.depth.saturating_add(1),
                    Some(parent.delegation_id.clone()),
                )
            }
            None => (self.store.capabilities(&delegator.principal_id), 1, None),
        };
        if depth > self.max_delegation_depth {
            return Err(crate::AgentError::InvalidRequest(
                "delegation depth exceeds policy".to_owned(),
            ));
        }
        if requested
            .iter()
            .any(|item| !parent_keys.contains(&item.key()))
        {
            return Err(crate::AgentError::InvalidRequest(
                "delegation cannot expand delegator capabilities".to_owned(),
            ));
        }
        let delegation = Delegation::new(
            &uuid::Uuid::new_v4().to_string(),
            delegator,
            delegate,
            requested,
            parent_id,
            expires_at,
            depth,
        )?;
        self.store.record_delegation(DelegationRecord {
            delegation_id: delegation.delegation_id.clone(),
            delegator_id: delegation.delegator.principal_id.clone(),
            delegate_id: delegation.delegate.principal_id.clone(),
            capabilities: delegation
                .capabilities
                .iter()
                .map(Capability::key)
                .collect(),
            parent_delegation_id: delegation.parent_delegation_id.clone(),
            depth: delegation.depth,
            expires_at: delegation.expires_at,
        });
        self.store.bump_revision();
        Ok(delegation)
    }

    pub fn authorize(&self, request: AuthorizationRequest) -> AuthorizationDecision {
        let deny = |reason: &str| self.deny(&request, reason);
        if self
            .store
            .is_principal_revoked(&request.principal.principal_id)
        {
            return deny("principal is revoked");
        }
        let key = request.capability.key();
        let granted = self
            .store
            .capabilities(&request.principal.principal_id)
            .contains(&key);
        if let Some(delegation) = request.delegation.as_ref() {
            if delegation.depth > self.max_delegation_depth {
                return deny("delegation depth exceeds policy");
            }
            if self
                .store
                .is_principal_revoked(&delegation.delegator.principal_id)
            {
                return deny("delegator is revoked");
            }
            if delegation.delegate != request.principal {
                return deny("delegation delegate does not match principal");
            }
            let Some(record) = self.store.delegation(&delegation.delegation_id) else {
                return deny("delegation is not registered");
            };
            if !self.delegation_matches(&record, delegation) {
                return deny("delegation record does not match");
            }
            if !self.delegation_chain_active(&record, Utc::now()) {
                return deny("delegation chain is revoked or expired");
            }
            if !delegation.capabilities.iter().any(|item| item.key() == key) {
                return deny("capability was not delegated");
            }
            if self.store.is_delegation_revoked(&delegation.delegation_id) {
                return deny("delegation is revoked");
            }
            let mut delegator_capabilities =
                self.store.capabilities(&delegation.delegator.principal_id);
            if let Some(parent_id) = record.parent_delegation_id.as_ref() {
                let Some(parent_record) = self.store.delegation(parent_id) else {
                    return deny("delegation chain is revoked or expired");
                };
                if !self.delegation_chain_active(&parent_record, Utc::now())
                    || parent_record.delegate_id != delegation.delegator.principal_id
                {
                    return deny("delegation chain is revoked or expired");
                }
                delegator_capabilities = parent_record.capabilities;
            }
            if !delegator_capabilities.contains(&key) {
                return deny("capability was not delegated from an authorized parent");
            }
        } else if !granted {
            return deny("capability is not explicitly granted");
        }
        AuthorizationDecision {
            request_id: request.request_id,
            allowed: true,
            reason: "explicit capability grant".to_owned(),
            policy_revision: self.policy_revision(),
        }
    }

    fn deny(&self, request: &AuthorizationRequest, reason: &str) -> AuthorizationDecision {
        AuthorizationDecision {
            request_id: request.request_id.clone(),
            allowed: false,
            reason: reason.to_owned(),
            policy_revision: self.policy_revision(),
        }
    }

    fn delegation_matches(&self, record: &DelegationRecord, delegation: &Delegation) -> bool {
        record.delegator_id == delegation.delegator.principal_id
            && record.delegate_id == delegation.delegate.principal_id
            && record.capabilities
                == delegation
                    .capabilities
                    .iter()
                    .map(Capability::key)
                    .collect()
            && record.parent_delegation_id == delegation.parent_delegation_id
            && record.depth == delegation.depth
            && record.expires_at == delegation.expires_at
    }

    fn delegation_chain_active(&self, record: &DelegationRecord, now: DateTime<Utc>) -> bool {
        let mut visited = std::collections::BTreeSet::new();
        let mut current = Some(record.clone());
        let mut depth = 0;
        while let Some(item) = current {
            if !visited.insert(item.delegation_id.clone()) || depth >= self.max_delegation_depth {
                return false;
            }
            depth += 1;
            if self.store.is_delegation_revoked(&item.delegation_id)
                || self.store.is_principal_revoked(&item.delegator_id)
                || self.store.is_principal_revoked(&item.delegate_id)
                || item.expires_at.map(|expiry| expiry <= now).unwrap_or(false)
            {
                return false;
            }
            current = item
                .parent_delegation_id
                .as_ref()
                .and_then(|parent_id| self.store.delegation(parent_id));
        }
        true
    }
}

impl crate::credentials::DelegationAuthority for PolicyBroker {
    fn validate_delegation(&self, delegation: &Delegation) -> bool {
        if self
            .store
            .is_principal_revoked(&delegation.delegator.principal_id)
            || self
                .store
                .is_principal_revoked(&delegation.delegate.principal_id)
        {
            return false;
        }
        let Some(record) = self.store.delegation(&delegation.delegation_id) else {
            return false;
        };
        if !self.delegation_matches(&record, delegation) {
            return false;
        }
        if delegation.depth > self.max_delegation_depth {
            return false;
        }
        self.delegation_chain_active(&record, Utc::now())
    }

    fn validate_credential_scope(
        &self,
        delegation_id: &str,
        principal: &Principal,
        capabilities: BTreeSet<Capability>,
    ) -> bool {
        let Some(record) = self.store.delegation(delegation_id) else {
            return false;
        };
        if record.delegate_id != principal.principal_id
            || self.store.is_principal_revoked(&principal.principal_id)
            || self.store.is_principal_revoked(&record.delegator_id)
        {
            return false;
        }
        if !capabilities
            .iter()
            .all(|capability| record.capabilities.contains(&capability.key()))
        {
            return false;
        }
        self.delegation_chain_active(&record, Utc::now())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::{Operation, PrincipalKind};

    fn capability() -> Capability {
        Capability::new("graph.read", "graph", Operation::Read).unwrap()
    }

    fn principal(id: &str) -> Principal {
        Principal::new(id, PrincipalKind::User).unwrap()
    }

    #[test]
    fn delegation_cannot_add_capability() {
        let parent = principal("parent");
        let child = principal("child");
        let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
        broker.grant(&parent, &[capability()]);
        let mut requested = BTreeSet::new();
        requested.insert(Capability::new("tool.execute", "tool", Operation::Execute).unwrap());
        let error = broker
            .create_delegation(parent, child, requested, None, None)
            .unwrap_err();
        assert!(matches!(error, crate::AgentError::InvalidRequest(_)));
    }

    #[test]
    fn unregistered_capability_is_fail_closed() {
        let broker = PolicyBroker::new("initial", 4, Arc::new(MemoryPolicyStore::new())).unwrap();
        let request = AuthorizationRequest {
            principal: principal("user"),
            capability: capability(),
            delegation: None,
            request_id: "request".to_owned(),
        };
        let decision = broker.authorize(request);
        assert!(!decision.allowed);
    }
}
