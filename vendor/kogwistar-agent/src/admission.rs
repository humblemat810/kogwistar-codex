use crate::security::{required, Capability};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolTrust {
    Core,
    External,
    Delegated,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ArtifactKind {
    Source,
    Wheel,
    Package,
    Oci,
}

pub trait ToolCallable: Send + Sync {
    fn call(&self, arguments: serde_json::Value) -> Result<serde_json::Value, crate::AgentError>;
}

pub type RegisteredTool = (ToolDescriptor, std::sync::Arc<dyn ToolCallable>);

fn sha256_hex(value: &str, field_name: &str) -> Result<String, crate::AgentError> {
    if value.len() != 64 || !value.chars().all(|character| character.is_ascii_hexdigit()) {
        return Err(crate::AgentError::InvalidRequest(format!(
            "{field_name} must be a SHA-256 hex digest"
        )));
    }
    Ok(value.to_ascii_lowercase())
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ToolDescriptor {
    pub tool_id: String,
    pub version: String,
    pub trust: ToolTrust,
    pub source_digest: String,
    pub capabilities: std::collections::BTreeSet<Capability>,
}

impl ToolDescriptor {
    pub fn new(
        tool_id: &str,
        version: &str,
        trust: ToolTrust,
        source_digest: &str,
        capabilities: std::collections::BTreeSet<Capability>,
    ) -> Result<Self, crate::AgentError> {
        if tool_id.trim().is_empty() || version.trim().is_empty() {
            return Err(crate::AgentError::InvalidRequest(
                "tool_id and version are required".to_owned(),
            ));
        }
        if tool_id
            .chars()
            .any(|character| (character as u32) < 32 || (character as u32) == 127)
        {
            return Err(crate::AgentError::InvalidRequest(
                "tool_id must not contain control characters".to_owned(),
            ));
        }
        if version
            .chars()
            .any(|character| (character as u32) < 32 || (character as u32) == 127)
        {
            return Err(crate::AgentError::InvalidRequest(
                "version must not contain control characters".to_owned(),
            ));
        }
        if trust != ToolTrust::Core {
            return Err(crate::AgentError::InvalidRequest(
                "only reviewed core tools may be admitted in-process".to_owned(),
            ));
        }
        Ok(Self {
            tool_id: required(tool_id, "tool_id")?,
            version: required(version, "version")?,
            trust,
            source_digest: sha256_hex(source_digest, "source_digest")?,
            capabilities,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SignedToolRelease {
    pub descriptor: ToolDescriptor,
    pub signature: String,
}

impl SignedToolRelease {
    pub fn payload(&self) -> Vec<u8> {
        let capabilities: Vec<serde_json::Value> = self
            .descriptor
            .capabilities
            .iter()
            .map(|capability| {
                serde_json::json!([
                    capability.name,
                    capability.resource,
                    serde_json::to_value(capability.operation).unwrap_or_default()
                ])
            })
            .collect();
        serde_json::to_vec(&serde_json::json!({
            "capabilities": capabilities,
            "source_digest": self.descriptor.source_digest,
            "tool_id": self.descriptor.tool_id,
            "trust": serde_json::to_value(self.descriptor.trust).unwrap_or_default(),
            "version": self.descriptor.version,
        }))
        .unwrap_or_default()
    }
}

pub struct ReleaseVerifier {
    trust_key: Vec<u8>,
}

impl ReleaseVerifier {
    pub fn new(trust_key: &[u8]) -> Result<Self, crate::AgentError> {
        if trust_key.len() < 32 {
            return Err(crate::AgentError::InvalidRequest(
                "trust_key must contain at least 256 bits".to_owned(),
            ));
        }
        Ok(Self {
            trust_key: trust_key.to_vec(),
        })
    }

    fn sign(&self, payload: &[u8]) -> String {
        let mut mac = HmacSha256::new_from_slice(&self.trust_key).expect("valid key length");
        mac.update(payload);
        format!("{:x}", mac.finalize().into_bytes())
    }

    fn verify_payload(&self, payload: &[u8], signature: &str) -> bool {
        self.sign(payload) == signature
    }

    pub fn sign_for_testing(&self, release: &SignedToolRelease) -> String {
        self.sign(&release.payload())
    }

    pub fn verify(&self, release: &SignedToolRelease) -> bool {
        self.verify_payload(&release.payload(), &release.signature)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SignedImageRelease {
    pub image: String,
    pub signature: String,
    pub tool_id: String,
}

impl SignedImageRelease {
    pub fn new(image: &str, signature: &str, tool_id: &str) -> Result<Self, crate::AgentError> {
        if !crate::security::is_pinned_image(image) {
            return Err(crate::AgentError::InvalidRequest(
                "image must be pinned by a valid SHA-256 digest".to_owned(),
            ));
        }
        if !tool_id.is_empty() && tool_id.trim().is_empty() {
            return Err(crate::AgentError::InvalidRequest(
                "tool_id must not be blank".to_owned(),
            ));
        }
        Ok(Self {
            image: image.to_owned(),
            signature: signature.to_owned(),
            tool_id: tool_id.to_owned(),
        })
    }

    pub fn payload(&self) -> Vec<u8> {
        let mut payload = serde_json::Map::new();
        payload.insert(
            "image".to_owned(),
            serde_json::Value::String(self.image.clone()),
        );
        if !self.tool_id.is_empty() {
            payload.insert(
                "tool_id".to_owned(),
                serde_json::Value::String(self.tool_id.clone()),
            );
        }
        serde_json::to_vec(&serde_json::Value::Object(payload)).unwrap_or_default()
    }
}

impl ReleaseVerifier {
    pub fn sign_image_for_testing(&self, release: &SignedImageRelease) -> String {
        self.sign(&release.payload())
    }

    pub fn verify_image(&self, release: &SignedImageRelease) -> bool {
        self.verify_payload(&release.payload(), &release.signature)
    }

    pub fn sign_artifact_for_testing(&self, manifest: &ArtifactManifest) -> String {
        self.sign(&manifest.payload())
    }

    pub fn verify_artifact(&self, manifest: &ArtifactManifest) -> bool {
        self.verify_payload(&manifest.payload(), &manifest.signature)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ArtifactManifest {
    pub artifact_kind: ArtifactKind,
    pub artifact_id: String,
    pub version: String,
    pub digest: String,
    pub tool_id: String,
    pub capabilities: std::collections::BTreeSet<Capability>,
    pub signer_id: String,
    pub signature: String,
}

impl ArtifactManifest {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        artifact_kind: ArtifactKind,
        artifact_id: &str,
        version: &str,
        digest: &str,
        tool_id: &str,
        capabilities: std::collections::BTreeSet<Capability>,
        signer_id: &str,
        signature: &str,
    ) -> Result<Self, crate::AgentError> {
        Ok(Self {
            artifact_kind,
            artifact_id: crate::security::required(artifact_id, "artifact_id")?,
            version: crate::security::required(version, "version")?,
            digest: sha256_hex(digest, "digest")?,
            tool_id: crate::security::required(tool_id, "tool_id")?,
            capabilities,
            signer_id: crate::security::required(signer_id, "signer_id")?,
            signature: signature.to_owned(),
        })
    }

    pub fn payload(&self) -> Vec<u8> {
        let capabilities: Vec<serde_json::Value> = self
            .capabilities
            .iter()
            .map(|capability| {
                serde_json::json!([
                    capability.name,
                    capability.resource,
                    serde_json::to_value(capability.operation).unwrap_or_default()
                ])
            })
            .collect();
        serde_json::to_vec(&serde_json::json!({
            "artifact_id": self.artifact_id,
            "artifact_kind": serde_json::to_value(self.artifact_kind).unwrap_or_default(),
            "capabilities": capabilities,
            "digest": self.digest,
            "signer_id": self.signer_id,
            "tool_id": self.tool_id,
            "version": self.version,
        }))
        .unwrap_or_default()
    }
}

pub struct ArtifactAdmission {
    verifier: Arc<ReleaseVerifier>,
    manifests: Mutex<BTreeMap<String, ArtifactManifest>>,
}

impl ArtifactAdmission {
    pub fn new(verifier: Arc<ReleaseVerifier>) -> Self {
        Self {
            verifier,
            manifests: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn admit(&self, manifest: ArtifactManifest) -> Result<(), crate::AgentError> {
        if !self.verifier.verify_artifact(&manifest) {
            return Err(crate::AgentError::InvalidRequest(
                "artifact manifest signature is invalid".to_owned(),
            ));
        }
        let mut manifests = self.manifests.lock().unwrap();
        if let Some(existing) = manifests.get(&manifest.digest) {
            if existing.tool_id != manifest.tool_id
                || existing.artifact_kind != manifest.artifact_kind
                || existing.artifact_id != manifest.artifact_id
            {
                return Err(crate::AgentError::InvalidRequest(
                    "artifact digest is already bound to a different artifact".to_owned(),
                ));
            }
        }
        manifests.insert(manifest.digest.clone(), manifest);
        Ok(())
    }

    pub fn is_admitted(&self, digest: &str, tool_id: Option<&str>) -> bool {
        let manifests = self.manifests.lock().unwrap();
        let Some(manifest) = manifests.get(digest) else {
            return false;
        };
        if !self.verifier.verify_artifact(manifest) {
            return false;
        }
        tool_id
            .map(|tool_id| manifest.tool_id == tool_id)
            .unwrap_or(true)
    }
}

pub struct ImageAdmission {
    verifier: std::sync::Arc<ReleaseVerifier>,
    releases: Mutex<BTreeMap<String, SignedImageRelease>>,
}

impl ImageAdmission {
    pub fn new(verifier: std::sync::Arc<ReleaseVerifier>) -> Self {
        Self {
            verifier,
            releases: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn admit(&self, release: SignedImageRelease) -> Result<(), crate::AgentError> {
        if !self.verifier.verify_image(&release) {
            return Err(crate::AgentError::InvalidRequest(
                "image release signature is invalid".to_owned(),
            ));
        }
        let mut releases = self.releases.lock().unwrap();
        if let Some(existing) = releases.get(&release.image) {
            if existing.tool_id != release.tool_id {
                return Err(crate::AgentError::InvalidRequest(
                    "image is already bound to a different tool".to_owned(),
                ));
            }
        }
        releases.insert(release.image.clone(), release);
        Ok(())
    }

    pub fn is_admitted(&self, image: &str, tool_id: Option<&str>) -> bool {
        let releases = self.releases.lock().unwrap();
        match releases.get(image) {
            Some(release) if self.verifier.verify_image(release) => {
                tool_id.is_none() || release.tool_id == tool_id.unwrap()
            }
            _ => false,
        }
    }
}

#[derive(Default)]
pub struct TrustedToolRegistry {
    tools: Mutex<BTreeMap<String, RegisteredTool>>,
}

impl TrustedToolRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_builtin(
        &self,
        descriptor: ToolDescriptor,
        implementation: std::sync::Arc<dyn ToolCallable>,
        approved_digest: &str,
        source_bytes: &[u8],
    ) -> Result<(), crate::AgentError> {
        if descriptor.trust != ToolTrust::Core {
            return Err(crate::AgentError::InvalidRequest(
                "only core tools may be registered".to_owned(),
            ));
        }
        if descriptor.source_digest != approved_digest {
            return Err(crate::AgentError::InvalidRequest(
                "tool digest is not approved".to_owned(),
            ));
        }
        if Self::digest_source(source_bytes) != descriptor.source_digest {
            return Err(crate::AgentError::InvalidRequest(
                "registered source does not match approved digest".to_owned(),
            ));
        }
        let mut tools = self.tools.lock().unwrap();
        if tools.contains_key(&descriptor.tool_id) {
            return Err(crate::AgentError::InvalidRequest(
                "tool ID is already registered".to_owned(),
            ));
        }
        tools.insert(descriptor.tool_id.clone(), (descriptor, implementation));
        Ok(())
    }

    pub fn register_signed_builtin(
        &self,
        release: SignedToolRelease,
        implementation: std::sync::Arc<dyn ToolCallable>,
        verifier: &ReleaseVerifier,
        source_bytes: &[u8],
    ) -> Result<(), crate::AgentError> {
        if !verifier.verify(&release) {
            return Err(crate::AgentError::InvalidRequest(
                "tool release signature is invalid".to_owned(),
            ));
        }
        let descriptor = release.descriptor;
        let approved_digest = descriptor.source_digest.clone();
        self.register_builtin(descriptor, implementation, &approved_digest, source_bytes)
    }

    pub fn get(&self, tool_id: &str) -> Result<RegisteredTool, crate::AgentError> {
        let tools = self.tools.lock().unwrap();
        tools.get(tool_id).cloned().ok_or_else(|| {
            crate::AgentError::InvalidRequest(format!("unknown admitted tool: {tool_id}"))
        })
    }

    pub fn digest_source(source: &[u8]) -> String {
        let mut digest = Sha256::new();
        digest.update(source);
        format!("{:x}", digest.finalize())
    }
}
