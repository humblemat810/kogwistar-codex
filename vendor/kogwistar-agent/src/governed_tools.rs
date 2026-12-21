//! Phase 5: Governed Tool Registry mapping Codex tools to agent external tool specs.
//!
//! Provides a registry that maps Codex internal tool names (e.g.,
//! upload_markdown_document, read_markdown_document) to governed external
//! tool specifications for policy-brokered document processing.

use crate::runner::ExternalToolSpec;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::RwLock;

/// Maps a Codex internal tool ID to an agent external tool specification.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CodexToolMapping {
    pub codex_tool_id: String,
    pub external_spec: ExternalToolSpec,
}

impl CodexToolMapping {
    pub fn new(codex_tool_id: &str, external_spec: ExternalToolSpec) -> Self {
        Self {
            codex_tool_id: codex_tool_id.to_owned(),
            external_spec,
        }
    }
}

/// Registry for mapping Codex tools to governed external tool specs.
///
/// Enables policy-brokered document processing where Codex tool calls
/// flow through the policy broker for authorization before execution.
pub struct GovernedToolRegistry {
    mappings: RwLock<BTreeMap<String, ExternalToolSpec>>,
}

impl GovernedToolRegistry {
    pub fn new() -> Self {
        Self {
            mappings: RwLock::new(BTreeMap::new()),
        }
    }

    /// Register a Codex tool with its external specification.
    pub fn register(&self, codex_tool_id: String, spec: ExternalToolSpec) {
        self.mappings.write().unwrap().insert(codex_tool_id, spec);
    }

    /// Look up the external spec for a Codex tool by ID.
    pub fn lookup(&self, codex_tool_id: &str) -> Option<ExternalToolSpec> {
        self.mappings.read().unwrap().get(codex_tool_id).cloned()
    }

    /// Check if a Codex tool is registered.
    pub fn contains(&self, codex_tool_id: &str) -> bool {
        self.mappings.read().unwrap().contains_key(codex_tool_id)
    }

    /// List all registered Codex tool IDs.
    pub fn iter(&self) -> Vec<String> {
        self.mappings.read().unwrap().keys().cloned().collect()
    }
}

impl Default for GovernedToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_spec() -> ExternalToolSpec {
        ExternalToolSpec {
            tool_id: "upload_doc".to_owned(),
            image: "python@sha256:".to_owned() + &"0".repeat(64),
            argv: vec!["python3".to_owned()],
            capabilities: vec![],
        }
    }

    #[test]
    fn registry_registers_and_looks_up() {
        let registry = GovernedToolRegistry::new();
        let spec = test_spec();
        registry.register("upload_markdown_document".to_owned(), spec.clone());
        let looked_up = registry.lookup("upload_markdown_document").unwrap();
        assert_eq!(looked_up.tool_id, spec.tool_id);
    }

    #[test]
    fn registry_contains_registered_tool() {
        let registry = GovernedToolRegistry::new();
        registry.register("read_markdown_document".to_owned(), test_spec());
        assert!(registry.contains("read_markdown_document"));
    }

    #[test]
    fn registry_returns_none_for_unknown_tool() {
        let registry = GovernedToolRegistry::new();
        assert!(registry.lookup("unknown_tool").is_none());
    }

    #[test]
    fn registry_iter_returns_all_tool_ids() {
        let registry = GovernedToolRegistry::new();
        registry.register("tool1".to_owned(), test_spec());
        registry.register("tool2".to_owned(), test_spec());
        let tools = registry.iter();
        assert_eq!(tools.len(), 2);
        assert!(tools.contains(&"tool1".to_owned()));
        assert!(tools.contains(&"tool2".to_owned()));
    }
}
