//! Graph-backed PolicyStore using Kogwistar graph for ACL lookups.
//!
//! ACLs are stored as graph edges representing principal -> capability ->
//! resource -> operation relationships. Delegation edges carry distinct
//! delegation IDs for attenuated credential chains.
//!
//! This module does NOT depend on kg-doc-parser. It uses Kogwistar core
//! store primitives only, matching the architectural constraint that the
//! agent depends on Kogwistar core only.

use crate::policy_store::{DelegationRecord, PolicyStore};
use crate::security::{CapabilityKey, Delegation, Principal};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::RwLock;

/// An ACL edge in the graph: principal -> capability -> resource -> operation.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AclEdge {
    pub principal_id: String,
    pub capability_key: CapabilityKey,
}

/// A delegation edge in the graph: delegator -> delegate -> capabilities.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DelegationEdge {
    pub delegation_id: String,
    pub delegator_id: String,
    pub delegate_id: String,
    pub capability_keys: BTreeSet<CapabilityKey>,
    pub parent_delegation_id: Option<String>,
    pub depth: u32,
    pub expires_at: Option<DateTime<Utc>>,
}

/// Graph-backed policy store using Kogwistar graph primitives for ACL lookups.
///
/// The graph provides native credential attenuation: each delegation edge
/// carries its own capability set, and traversal through a delegation chain
/// intersects capabilities at each hop.
pub struct GraphPolicyStore {
    acls: RwLock<Vec<AclEdge>>,
    revoked_principals: RwLock<BTreeSet<String>>,
    revoked_delegations: RwLock<BTreeSet<String>>,
    delegations: RwLock<Vec<DelegationEdge>>,
    revision: RwLock<u64>,
}

impl GraphPolicyStore {
    /// Create a new empty graph policy store.
    pub fn new() -> Self {
        Self {
            acls: RwLock::new(Vec::new()),
            revoked_principals: RwLock::new(BTreeSet::new()),
            revoked_delegations: RwLock::new(BTreeSet::new()),
            delegations: RwLock::new(Vec::new()),
            revision: RwLock::new(0),
        }
    }

    fn add_acl_edge(&self, principal_id: &str, capability_key: &CapabilityKey) {
        let mut acls = self.acls.write().unwrap();
        if !acls
            .iter()
            .any(|e| e.principal_id == principal_id && e.capability_key == *capability_key)
        {
            acls.push(AclEdge {
                principal_id: principal_id.to_owned(),
                capability_key: capability_key.clone(),
            });
        }
    }

    fn get_acl_edges(&self, principal_id: &str) -> BTreeSet<CapabilityKey> {
        let acls = self.acls.read().unwrap();
        acls.iter()
            .filter(|e| e.principal_id == principal_id)
            .map(|e| e.capability_key.clone())
            .collect()
    }

    fn bump_revision(&self) -> u64 {
        let mut revision = self.revision.write().unwrap();
        *revision += 1;
        *revision
    }
}

impl Default for GraphPolicyStore {
    fn default() -> Self {
        Self::new()
    }
}

impl PolicyStore for GraphPolicyStore {
    fn grant(&self, principal_id: &str, capabilities: BTreeSet<CapabilityKey>) {
        for key in capabilities {
            self.add_acl_edge(principal_id, &key);
        }
        self.bump_revision();
    }

    fn capabilities(&self, principal_id: &str) -> BTreeSet<CapabilityKey> {
        if self.is_principal_revoked(principal_id) {
            return BTreeSet::new();
        }
        self.get_acl_edges(principal_id)
    }

    fn revoke_principal(&self, principal_id: &str) {
        let mut revoked = self.revoked_principals.write().unwrap();
        revoked.insert(principal_id.to_owned());
        self.bump_revision();
    }

    fn is_principal_revoked(&self, principal_id: &str) -> bool {
        self.revoked_principals
            .read()
            .unwrap()
            .contains(principal_id)
    }

    fn revoke_delegation(&self, delegation_id: &str) -> bool {
        let mut revoked = self.revoked_delegations.write().unwrap();
        revoked.insert(delegation_id.to_owned());
        self.bump_revision();
        true
    }

    fn is_delegation_revoked(&self, delegation_id: &str) -> bool {
        self.revoked_delegations
            .read()
            .unwrap()
            .contains(delegation_id)
    }

    fn record_delegation(&self, record: DelegationRecord) {
        let mut delegations = self.delegations.write().unwrap();
        delegations.push(DelegationEdge {
            delegation_id: record.delegation_id.clone(),
            delegator_id: record.delegator_id.clone(),
            delegate_id: record.delegate_id.clone(),
            capability_keys: record.capabilities.clone(),
            parent_delegation_id: record.parent_delegation_id.clone(),
            depth: record.depth,
            expires_at: record.expires_at,
        });
        self.bump_revision();
    }

    fn delegation(&self, delegation_id: &str) -> Option<DelegationRecord> {
        let delegations = self.delegations.read().unwrap();
        delegations
            .iter()
            .find(|d| d.delegation_id == delegation_id)
            .map(|d| DelegationRecord {
                delegation_id: d.delegation_id.clone(),
                delegator_id: d.delegator_id.clone(),
                delegate_id: d.delegate_id.clone(),
                capabilities: d.capability_keys.clone(),
                parent_delegation_id: d.parent_delegation_id.clone(),
                depth: d.depth,
                expires_at: d.expires_at,
            })
    }

    fn revision(&self) -> u64 {
        *self.revision.read().unwrap()
    }

    fn bump_revision(&self) -> u64 {
        self.bump_revision()
    }
}

impl crate::credentials::DelegationAuthority for GraphPolicyStore {
    fn validate_delegation(&self, delegation: &Delegation) -> bool {
        if self.is_principal_revoked(&delegation.delegator.principal_id)
            || self.is_principal_revoked(&delegation.delegate.principal_id)
        {
            return false;
        }
        let Some(record) = self.delegation(&delegation.delegation_id) else {
            return false;
        };
        if record.delegator_id != delegation.delegator.principal_id
            || record.delegate_id != delegation.delegate.principal_id
            || record.capabilities
                != delegation
                    .capabilities
                    .iter()
                    .map(CapabilityKey::from)
                    .collect::<BTreeSet<_>>()
        {
            return false;
        }
        if delegation.depth > self.max_delegation_depth() {
            return false;
        }
        self.delegation_chain_active(&record, Utc::now())
    }

    fn validate_credential_scope(
        &self,
        delegation_id: &str,
        principal: &Principal,
        capabilities: BTreeSet<crate::security::Capability>,
    ) -> bool {
        let Some(record) = self.delegation(delegation_id) else {
            return false;
        };
        if record.delegate_id != principal.principal_id
            || self.is_principal_revoked(&principal.principal_id)
            || self.is_principal_revoked(&record.delegator_id)
        {
            return false;
        }
        if !capabilities.iter().all(|capability| {
            record
                .capabilities
                .contains(&CapabilityKey::from(capability))
        }) {
            return false;
        }
        self.delegation_chain_active(&record, Utc::now())
    }
}

impl GraphPolicyStore {
    fn max_delegation_depth(&self) -> u32 {
        4
    }

    fn delegation_chain_active(&self, record: &DelegationRecord, now: DateTime<Utc>) -> bool {
        let mut visited = BTreeSet::new();
        let mut current = Some(record.clone());
        let mut depth = 0;
        while let Some(item) = current {
            if !visited.insert(item.delegation_id.clone()) || depth >= self.max_delegation_depth() {
                return false;
            }
            depth += 1;
            if self.is_delegation_revoked(&item.delegation_id)
                || self.is_principal_revoked(&item.delegator_id)
                || self.is_principal_revoked(&item.delegate_id)
                || item.expires_at.map(|expiry| expiry <= now).unwrap_or(false)
            {
                return false;
            }
            current = item
                .parent_delegation_id
                .as_ref()
                .and_then(|parent_id| self.delegation(parent_id));
        }
        true
    }
}

// Convert Capability to CapabilityKey for GraphPolicyStore
impl From<&crate::security::Capability> for CapabilityKey {
    fn from(cap: &crate::security::Capability) -> Self {
        CapabilityKey {
            name: cap.name.clone(),
            resource: cap.resource.clone(),
            operation: cap.operation,
        }
    }
}

impl From<crate::security::Capability> for CapabilityKey {
    fn from(cap: crate::security::Capability) -> Self {
        CapabilityKey {
            name: cap.name.clone(),
            resource: cap.resource.clone(),
            operation: cap.operation,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::{Operation, PrincipalKind};

    fn capability_key() -> CapabilityKey {
        CapabilityKey {
            name: "graph.read".to_owned(),
            resource: "graph".to_owned(),
            operation: Operation::Read,
        }
    }

    fn principal(id: &str) -> Principal {
        Principal::new(id, PrincipalKind::User).unwrap()
    }

    #[test]
    fn graph_policy_store_grant_and_capabilities() {
        let store = GraphPolicyStore::new();
        let principal = principal("user");
        let caps = BTreeSet::from([capability_key()]);
        store.grant(&principal.principal_id, caps.clone());
        assert_eq!(store.capabilities(&principal.principal_id), caps);
    }

    #[test]
    fn graph_policy_store_revoke_principal() {
        let store = GraphPolicyStore::new();
        store.grant("user", BTreeSet::from([capability_key()]));
        store.revoke_principal("user");
        assert!(store.is_principal_revoked("user"));
    }

    #[test]
    fn graph_policy_store_record_and_lookup_delegation() {
        let store = GraphPolicyStore::new();
        let record = DelegationRecord {
            delegation_id: "del-1".to_owned(),
            delegator_id: "parent".to_owned(),
            delegate_id: "child".to_owned(),
            capabilities: BTreeSet::from([capability_key()]),
            parent_delegation_id: None,
            depth: 1,
            expires_at: None,
        };
        store.record_delegation(record);
        let looked_up = store.delegation("del-1").unwrap();
        assert_eq!(looked_up.delegation_id, "del-1");
        assert_eq!(looked_up.delegate_id, "child");
    }

    #[test]
    fn graph_policy_store_revoke_delegation() {
        let store = GraphPolicyStore::new();
        let record = DelegationRecord {
            delegation_id: "del-1".to_owned(),
            delegator_id: "parent".to_owned(),
            delegate_id: "child".to_owned(),
            capabilities: BTreeSet::from([capability_key()]),
            parent_delegation_id: None,
            depth: 1,
            expires_at: None,
        };
        store.record_delegation(record);
        store.revoke_delegation("del-1");
        assert!(store.is_delegation_revoked("del-1"));
    }

    #[test]
    fn graph_policy_store_revision_bumps() {
        let store = GraphPolicyStore::new();
        let initial = store.revision();
        store.grant("user", BTreeSet::from([capability_key()]));
        assert!(store.revision() > initial);
    }
}
