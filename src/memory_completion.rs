//! Bounded model-completion seam for the in-process memory consumers.
//!
//! The vendor reaches the model through the heavyweight `ModelProvider`
//! trait, which also carries authentication, account, and API-provider
//! context built from the session auth (`auth_provider_from_auth`). This
//! seam keeps only the fields the memory consumers actually need — model,
//! system prompt, and input text — so the extraction and consolidation
//! contracts stay testable provider-free. A provider-backed implementation
//! binds the real `ModelProvider` when the binary/E2E milestone lands.

use anyhow::{Result, bail};
use async_trait::async_trait;

/// One bounded completion request from a memory consumer to the model.
#[derive(Clone, Debug)]
pub struct MemoryCompletionRequest {
    pub model: String,
    pub system_prompt: String,
    pub input_text: String,
}

/// Seam for the single-shot completion calls the memory consumers make.
#[async_trait]
pub trait MemoryCompletionClient: Send + Sync {
    async fn complete(&self, request: &MemoryCompletionRequest) -> Result<String>;
}

/// Placeholder completion client used until a provider-backed client is
/// wired into the binary. Every call fails; the workers record the failure
/// through their existing vendor failure paths instead of producing
/// memories, so startup never fabricates memory content.
#[derive(Clone, Copy, Debug, Default)]
pub struct UnavailableMemoryCompletion;

#[async_trait]
impl MemoryCompletionClient for UnavailableMemoryCompletion {
    async fn complete(&self, _request: &MemoryCompletionRequest) -> Result<String> {
        bail!("no memory completion client is wired for this process")
    }
}
