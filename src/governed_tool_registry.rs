//! Governed tool registry mapping Codex tool IDs to external tool specs.

use kogwistar_agent::runner::ExternalToolSpec;
use std::collections::HashMap;

/// Registry of governed external tools.
///
/// Tool IDs are canonical Codex tool identifiers. Each declared tool carries a
/// digest-pinned image, argument vector, and the scoped capabilities it may
/// exercise. Model proposals can only name declared tools; the declared image
/// and arguments are authoritative.
#[derive(Clone, Default)]
pub struct GovernedToolRegistry {
    tools: HashMap<String, ExternalToolSpec>,
}

impl GovernedToolRegistry {
    pub fn new() -> Self {
        Self {
            tools: HashMap::new(),
        }
    }

    /// Register an external tool. Fails if the tool ID is already registered.
    pub fn register(&mut self, spec: ExternalToolSpec) -> Result<(), String> {
        if self.tools.contains_key(&spec.tool_id) {
            return Err(format!("tool already registered: {}", spec.tool_id));
        }
        self.tools.insert(spec.tool_id.clone(), spec);
        Ok(())
    }

    /// Look up a registered tool by ID.
    pub fn get(&self, tool_id: &str) -> Result<&ExternalToolSpec, String> {
        self.tools
            .get(tool_id)
            .ok_or_else(|| format!("unknown tool: {tool_id}"))
    }

    /// Number of registered tools.
    pub fn len(&self) -> usize {
        self.tools.len()
    }

    /// Whether the registry is empty.
    pub fn is_empty(&self) -> bool {
        self.tools.is_empty()
    }
}

impl std::fmt::Debug for GovernedToolRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GovernedToolRegistry")
            .field("tools", &self.tools.keys().collect::<Vec<_>>())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_and_get_tool() {
        let mut registry = GovernedToolRegistry::new();
        let spec = ExternalToolSpec {
            tool_id: "codex.attachments.ingest".to_owned(),
            image: "kogwistar/codex-parser@sha256:deadbeef".to_owned(),
            argv: vec!["--mode".to_owned(), "page-index".to_owned()],
            capabilities: vec![],
        };
        assert!(registry.register(spec.clone()).is_ok());
        assert_eq!(registry.get("codex.attachments.ingest").unwrap(), &spec);
        assert!(registry.get("codex.attachments.replace").is_err());
        assert!(registry.register(spec).is_err());
        assert_eq!(registry.len(), 1);
    }

    #[test]
    fn duplicate_registration_rejected() {
        let mut registry = GovernedToolRegistry::new();
        let spec = ExternalToolSpec {
            tool_id: "codex.test.tool".to_owned(),
            image: "test@sha256:0000000000000000000000000000000000000000000000000000000000000000"
                .to_owned(),
            argv: Vec::new(),
            capabilities: vec![],
        };
        registry.register(spec.clone()).unwrap();
        assert!(registry.register(spec).is_err());
    }
}
