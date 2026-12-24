use crate::security::{Capability, Principal, PrincipalKind};
use crate::AgentError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CoreAgentProfile {
    pub agent_id: String,
    pub workflow_id: String,
    pub model_profile: String,
    pub requested_tool_capabilities: Vec<String>,
    pub acl_required: bool,
}

fn non_empty(value: &str) -> Result<String, AgentError> {
    let text = value.trim();
    if text.is_empty() {
        return Err(AgentError::InvalidRequest(value.to_owned()));
    }
    Ok(text.to_owned())
}

fn clean_names(values: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut names = Vec::new();
    for value in values {
        let name = value.trim().to_lowercase();
        if !name.is_empty()
            && name.chars().all(|character| character as u32 != 42)
            && !names.contains(&name)
        {
            names.push(name);
        }
    }
    names
}

pub fn to_core_profile(
    principal: &Principal,
    workflow_id: &str,
    capabilities: &[Capability],
    model_profile: &str,
) -> Result<CoreAgentProfile, AgentError> {
    if principal.kind != PrincipalKind::Agent {
        return Err(AgentError::InvalidRequest(principal.principal_id.clone()));
    }
    let agent_id = non_empty(&principal.principal_id)?;
    let workflow_id = non_empty(workflow_id)?;
    let model_profile = non_empty(model_profile)?;
    let requested_tool_capabilities = capabilities
        .iter()
        .map(|capability| capability.name.clone())
        .collect::<BTreeSet<_>>();
    Ok(CoreAgentProfile {
        agent_id,
        workflow_id,
        model_profile,
        requested_tool_capabilities: clean_names(requested_tool_capabilities),
        acl_required: true,
    })
}
