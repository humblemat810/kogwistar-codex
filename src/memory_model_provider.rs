//! CODEX-08 auth-bound memory completion client.
//!
//! This client binds the vendor `ModelProvider` streaming path that the
//! vendor's own detached memory pipeline uses in
//! `MemoryStartupContext::stream_stage_one_prompt`. It mirrors that loop:
//! build a `ModelClient` session per completion, stream the response,
//! accumulate `OutputTextDelta` text, fall back to the finished output item
//! when no delta arrived, and stop at `Completed`.
//!
//! Seam deviation (ADR-002 #1): the vendor labels detached memory requests
//! with `CodexResponsesRequestKind::Memory` via
//! `detached_memory_responses_metadata`, which requires a `ThreadManager`.
//! The one-shot binary runs the startup memory pipeline before any
//! `ThreadManager` exists, so this client uses the publicly exported
//! `codex_core::test_support::responses_metadata` constructor with the `Turn`
//! request kind. Completion semantics — stream decoding, output-item
//! fallback, and error mapping — are unchanged; only the request label and
//! the git-workspace/policy metadata enrichments differ.

use std::sync::Arc;

use anyhow::Context;
use anyhow::Result;
use async_trait::async_trait;
use codex_core::ModelClient;
use codex_core::Prompt;
use codex_core::ResponseEvent;
use codex_core::content_items_to_text;
use codex_core::test_support::TestCodexResponsesRequestKind;
use codex_core::test_support::responses_metadata;
use codex_http_client::HttpClientFactory;
use codex_login::AgentIdentityAuthPolicy;
use codex_login::AuthManager;
use codex_login::CodexAuth;
use codex_model_provider::SharedModelProvider;
use codex_model_provider::WorkspaceRoutingContext;
use codex_models_manager::model_info::model_info_from_slug;
use codex_otel::SessionTelemetry;
use codex_otel::TelemetryAuthMode;
use codex_protocol::ThreadId;
use codex_protocol::config_types::ReasoningSummary;
use codex_protocol::models::BaseInstructions;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::SessionSource;
use codex_rollout_trace::InferenceTraceContext;
use codex_thread_context_ids::ThreadContextIds;
use futures::StreamExt;

use crate::memory_completion::MemoryCompletionClient;
use crate::memory_completion::MemoryCompletionRequest;

/// Terminal type reported for memory completion telemetry. The vendor reads
/// this from terminal detection; the one-shot binary has no interactive
/// terminal, so a stable constant is used.
const MEMORY_COMPLETION_TERMINAL_TYPE: &str = "kogwistar-codex";

/// Auth-bound `MemoryCompletionClient` over the vendor `ModelProvider`.
///
/// The provider carries the session auth it was created with
/// (`create_model_provider(info, Some(auth_manager))`); the optional
/// `auth_manager` is retained only to enrich completion telemetry with the
/// account identity, mirroring the vendor `build_session_telemetry`. Each
/// `complete` call runs an independent `ModelClient` session with a fresh
/// `ThreadId`, so completions never share request state.
pub struct ModelModelProviderClient {
    provider: SharedModelProvider,
    auth_manager: Option<Arc<AuthManager>>,
    installation_id: String,
    originator: String,
    session_source: SessionSource,
    http_client_factory: HttpClientFactory,
    workspace_routing: WorkspaceRoutingContext,
}

impl ModelModelProviderClient {
    /// Builds a client over an already auth-bound `SharedModelProvider`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        provider: SharedModelProvider,
        auth_manager: Option<Arc<AuthManager>>,
        installation_id: String,
        originator: String,
        session_source: SessionSource,
        http_client_factory: HttpClientFactory,
        workspace_routing: WorkspaceRoutingContext,
    ) -> Self {
        Self {
            provider,
            auth_manager,
            installation_id,
            originator,
            session_source,
            http_client_factory,
            workspace_routing,
        }
    }

    /// Builds the vendor telemetry envelope for one completion, enriching the
    /// account identity from the auth manager when present.
    fn session_telemetry(&self, thread_id: ThreadId, model: &str) -> SessionTelemetry {
        let auth = self
            .auth_manager
            .as_ref()
            .and_then(|manager| manager.auth_cached());
        let auth = auth.as_ref();
        let auth_mode = auth.map(CodexAuth::auth_mode).map(TelemetryAuthMode::from);
        let account_id = auth.and_then(CodexAuth::get_account_id);
        let account_email = auth.and_then(CodexAuth::get_account_email);
        SessionTelemetry::new(
            thread_id,
            model,
            model,
            account_id,
            account_email,
            auth_mode,
            self.originator.clone(),
            /*log_user_prompts*/ false,
            MEMORY_COMPLETION_TERMINAL_TYPE.to_owned(),
            self.session_source.clone(),
        )
    }

    /// Builds the single-turn prompt the memory consumers send: the input text
    /// as a user message and the consumer system prompt as base instructions.
    fn build_prompt(&self, request: &MemoryCompletionRequest) -> Prompt {
        let mut prompt = Prompt::default();
        prompt.input = vec![ResponseItem::Message {
            encrypted_content: None,
            status: None,
            id: None,
            role: "user".to_owned(),
            content: vec![ContentItem::InputText {
                text: request.input_text.clone(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        }];
        prompt.base_instructions = BaseInstructions {
            text: request.system_prompt.clone(),
            provenance: None,
        };
        prompt
    }
}

#[async_trait]
impl MemoryCompletionClient for ModelModelProviderClient {
    /// Streams one bounded completion through the vendor `ModelProvider` path
    /// and returns the accumulated assistant text.
    async fn complete(&self, request: &MemoryCompletionRequest) -> Result<String> {
        let thread_id = ThreadId::new();
        let context_ids = ThreadContextIds::for_thread();
        let model_info = model_info_from_slug(&request.model);
        let session_telemetry = self.session_telemetry(thread_id, &request.model);
        let thread_id_string = thread_id.to_string();
        let metadata = responses_metadata(
            &self.installation_id,
            &thread_id_string,
            &thread_id_string,
            /*turn_id*/ None,
            format!("{thread_id_string}:0"),
            &self.session_source,
            /*parent_thread_id*/ None,
            TestCodexResponsesRequestKind::Turn,
        );

        let model_client = ModelClient::new(
            Arc::clone(&self.provider),
            AgentIdentityAuthPolicy::JwtOnly,
            thread_id,
            context_ids,
            self.session_source.clone(),
            self.originator.clone(),
            /*model_verbosity*/ None,
            /*content_item_kinds_enabled*/ false,
            /*reasoning_effort_override_enabled*/ false,
            /*enable_request_compression*/ false,
            /*include_timing_metrics*/ false,
            /*beta_features_header*/ None,
            /*concurrent_reasoning_summaries_enabled*/ false,
            /*output_token_replay_enabled*/ false,
            /*attestation_provider*/ None,
            self.http_client_factory.clone(),
            self.workspace_routing.clone(),
            Vec::new(),
        );

        let mut client_session = model_client.new_session();
        let prompt = Arc::new(self.build_prompt(request));
        let mut stream = client_session
            .stream(
                &prompt,
                &model_info,
                &session_telemetry,
                /*effort*/ None,
                ReasoningSummary::None,
                /*service_tier*/ None,
                &metadata,
                &InferenceTraceContext::disabled(),
            )
            .await
            .context("start memory completion stream")?;

        let mut result = String::new();
        while let Some(message) = stream.next().await.transpose()? {
            match message {
                ResponseEvent::OutputTextDelta(delta) => result.push_str(&delta),
                ResponseEvent::OutputItemDone(item) => {
                    if result.is_empty()
                        && let ResponseItem::Message { content, .. } = item
                        && let Some(text) = content_items_to_text(&content)
                    {
                        result.push_str(&text);
                    }
                }
                ResponseEvent::Completed { .. } => break,
                _ => {}
            }
        }
        Ok(result)
    }
}
