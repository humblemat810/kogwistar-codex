use std::collections::BTreeMap;
use std::collections::HashMap;
use std::future::Future;
use std::io::IsTerminal;
use std::io::Read;
use std::io::Write;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::Context;
use anyhow::bail;
use clap::Parser;
use codex_core_api::AbsolutePathBuf;
use codex_core_api::AltScreenMode;
use codex_core_api::ApprovalsReviewer;
use codex_core_api::Arg0DispatchPaths;
use codex_core_api::AskForApproval;
use codex_core_api::AuthKeyringBackendKind;
use codex_core_api::AuthManager;
use codex_core_api::AutoCompactTokenLimitScope;
use codex_core_api::CodexAppsToolsCache;
use codex_core_api::CodexHomeUserInstructionsProvider;
use codex_core_api::CodexThread;
use codex_core_api::Config;
use codex_core_api::ConfigLayerStack;
use codex_core_api::ConfigLoadOptions;
use codex_core_api::ConfigRequirements;
use codex_core_api::ConfigRequirementsToml;
use codex_core_api::Constrained;
use codex_core_api::EnvironmentManager;
use codex_core_api::EventMsg;
use codex_core_api::ExecServerRuntimeOptions;
use codex_core_api::ExtensionRegistryBuilder;
use codex_core_api::Feature;
use codex_core_api::Features;
use codex_core_api::GhostSnapshotConfig;
use codex_core_api::History;
use codex_core_api::MemoriesConfig;
use codex_core_api::ModelAvailabilityNuxConfig;
use codex_core_api::ModelCatalogSettings;
use codex_core_api::MultiAgentV2Config;
use codex_core_api::NewThread;
use codex_core_api::Notice;
use codex_core_api::OPENAI_PROVIDER_ID;
use codex_core_api::OtelConfig;
use codex_core_api::PermissionProfile;
use codex_core_api::Permissions;
use codex_core_api::ProjectConfig;
use codex_core_api::RealtimeAudioConfig;
use codex_core_api::RealtimeConfig;
use codex_core_api::SessionPickerViewMode;
use codex_core_api::SessionSource;
use codex_core_api::SqliteConfig;
use codex_core_api::StartIfIdleSubmission;
use codex_core_api::StartThreadOptions;
use codex_core_api::TerminalResizeReflowConfig;
use codex_core_api::ThreadManager;
use codex_core_api::ThreadStoreConfig;
use codex_core_api::ToolSuggestConfig;
use codex_core_api::TuiKeymap;
use codex_core_api::TuiNotificationSettings;
use codex_core_api::TuiPetAnchor;
use codex_core_api::TurnInputRequest;
use codex_core_api::UriBasedFileOpener;
use codex_core_api::UserInput;
use codex_core_api::WebSearchMode;
use codex_core_api::arg0_dispatch_or_else;
use codex_core_api::bootstrap_auth_config;
use codex_core_api::built_in_model_providers;
use codex_core_api::find_codex_home;
use codex_core_api::install_image_generation_extension;
use codex_core_api::item_event_to_server_notification;
use codex_core_api::load_config_toml_with_layer_stack;
use codex_core_api::resolve_bootstrap_respect_system_proxy;
use codex_core_api::resolve_installation_id;
use codex_core_api::set_default_originator;
use codex_login::default_client::originator;
use codex_model_provider::create_model_provider;
use codex_thread_store::{LoadThreadHistoryParams, ThreadStore};
use kogwistar_codex::{
    InternalConsolidationAgentRunner, KogwistarAgentGraphStore, KogwistarAttachmentStore,
    KogwistarThreadStore, MemoryConsumerModels, MemoryStartupConsumerLimits, MemoryStartupParams,
    ModelModelProviderClient, StoreRolloutSource, ThreadManagerInternalConsolidationThreadRuntime,
    build_internal_consolidation_config, build_memory_startup_pipeline, history_summary,
};
use kogwistar_contracts::GraphModelEnvelope;
use kogwistar_store::{
    AppliedGraphMutation, GraphAuthorityCapability, GraphIncidentEdgeRead, GraphMutation,
    GraphMutationBatch, GraphMutationStore, GraphProjectionPageRead, GraphProjectionRead,
    GraphProjectionVectorQuery, GraphRecord, StoreResult, VectorMatch,
};
use kogwistar_store_memory::InMemoryStore;
use kogwistar_store_postgres::{GraphTableNames, PostgresStore};

enum KogwistarBackend {
    InMemory(InMemoryStore),
    Postgres(Box<PostgresStore>),
}

macro_rules! dispatch_graph_store {
    ($self:expr, $method:ident($($argument:expr),* $(,)?)) => {
        Box::pin(async move {
            match $self {
                Self::InMemory(store) => {
                    <InMemoryStore as GraphMutationStore>::$method(store, $($argument),*).await
                }
                Self::Postgres(store) => {
                    <PostgresStore as GraphMutationStore>::$method(store, $($argument),*).await
                }
            }
        })
    };
}

#[allow(refining_impl_trait)]
impl GraphMutationStore for KogwistarBackend {
    fn graph_authority_capability(&self) -> GraphAuthorityCapability {
        match self {
            Self::InMemory(store) => store.graph_authority_capability(),
            Self::Postgres(store) => store.graph_authority_capability(),
        }
    }

    fn apply_graph_mutation(
        &self,
        mutation: GraphMutation,
    ) -> Pin<Box<dyn Future<Output = StoreResult<AppliedGraphMutation>> + Send + '_>> {
        dispatch_graph_store!(self, apply_graph_mutation(mutation))
    }

    fn apply_graph_mutations_atomic(
        &self,
        mutations: Vec<GraphMutation>,
    ) -> Pin<Box<dyn Future<Output = StoreResult<Vec<AppliedGraphMutation>>> + Send + '_>> {
        dispatch_graph_store!(self, apply_graph_mutations_atomic(mutations))
    }

    fn apply_graph_mutations_with_index_jobs_atomic(
        &self,
        batch: GraphMutationBatch,
    ) -> Pin<Box<dyn Future<Output = StoreResult<Vec<AppliedGraphMutation>>> + Send + '_>> {
        dispatch_graph_store!(self, apply_graph_mutations_with_index_jobs_atomic(batch))
    }

    fn apply_typed_graph_mutation(
        &self,
        mutation: GraphMutation,
        envelope: GraphModelEnvelope,
    ) -> Pin<Box<dyn Future<Output = StoreResult<AppliedGraphMutation>> + Send + '_>> {
        dispatch_graph_store!(self, apply_typed_graph_mutation(mutation, envelope))
    }

    fn graph_projection_records(
        &self,
        read: GraphProjectionRead,
    ) -> Pin<Box<dyn Future<Output = StoreResult<Vec<GraphRecord>>> + Send + '_>> {
        dispatch_graph_store!(self, graph_projection_records(read))
    }

    fn graph_incident_edges(
        &self,
        read: GraphIncidentEdgeRead,
    ) -> Pin<Box<dyn Future<Output = StoreResult<Vec<GraphRecord>>> + Send + '_>> {
        dispatch_graph_store!(self, graph_incident_edges(read))
    }

    fn graph_projection_page(
        &self,
        read: GraphProjectionPageRead,
    ) -> Pin<Box<dyn Future<Output = StoreResult<Vec<GraphRecord>>> + Send + '_>> {
        dispatch_graph_store!(self, graph_projection_page(read))
    }

    fn graph_projection_vector_query(
        &self,
        query: GraphProjectionVectorQuery,
    ) -> Pin<Box<dyn Future<Output = StoreResult<Vec<VectorMatch>>> + Send + '_>> {
        dispatch_graph_store!(self, graph_projection_vector_query(query))
    }

    fn graph_projection_vector_query_excluding_metadata(
        &self,
        query: GraphProjectionVectorQuery,
        metadata_not_equals: BTreeMap<String, serde_json::Value>,
    ) -> Pin<Box<dyn Future<Output = StoreResult<Vec<VectorMatch>>> + Send + '_>> {
        dispatch_graph_store!(
            self,
            graph_projection_vector_query_excluding_metadata(query, metadata_not_equals)
        )
    }

    fn graph_projection_vector_query_nodes_as_of(
        &self,
        query: GraphProjectionVectorQuery,
        metadata_not_equals: BTreeMap<String, serde_json::Value>,
        as_of_ts: &str,
        follow_redirects: bool,
        max_redirect_hops: usize,
    ) -> Pin<Box<dyn Future<Output = StoreResult<Vec<VectorMatch>>> + Send + '_>> {
        let as_of_ts = as_of_ts.to_owned();
        dispatch_graph_store!(
            self,
            graph_projection_vector_query_nodes_as_of(
                query,
                metadata_not_equals,
                &as_of_ts,
                follow_redirects,
                max_redirect_hops,
            )
        )
    }
}
#[derive(Debug, Parser)]
#[command(
    name = "codex-thread-manager-sample",
    about = "Run one Codex turn through ThreadManager and print mapped notifications as newline-delimited JSON."
)]
struct Args {
    /// Override the model for this run.
    #[arg(long, value_name = "MODEL")]
    model: Option<String>,

    /// PostgreSQL DSN for durable Kogwistar backend (enables CODEX-11 durable mode).
    /// When set, all Kogwistar stores use PostgreSQL instead of in-memory storage.
    #[arg(long, value_name = "DSN", env = "KOGWISTAR_POSTGRES_DSN")]
    postgres_dsn: Option<String>,

    /// Prompt text. If omitted, the prompt is read from piped stdin.
    #[arg(value_name = "PROMPT", num_args = 0.., trailing_var_arg = true)]
    prompt: Vec<String>,
}

fn main() -> anyhow::Result<()> {
    arg0_dispatch_or_else(run_main)
}

async fn run_main(arg0_paths: Arg0DispatchPaths) -> anyhow::Result<()> {
    if let Err(err) = set_default_originator("codex_thread_manager_sample".to_string()) {
        tracing::warn!("failed to set originator: {err:?}");
    }

    let args = Args::parse();
    let prompt = if args.prompt.is_empty() {
        if std::io::stdin().is_terminal() {
            bail!("no prompt provided; pass a prompt argument or pipe one into stdin");
        }

        let mut prompt = String::new();
        std::io::stdin()
            .read_to_string(&mut prompt)
            .context("read prompt from stdin")?;
        let prompt = prompt.replace("\r\n", "\n").replace('\r', "\n");
        if prompt.trim().is_empty() {
            bail!("no prompt provided via stdin");
        }
        prompt
    } else {
        args.prompt.join(" ")
    };

    let config = new_config(args.model, arg0_paths).await?;
    let workspace_id = "default".to_owned();

    let backend: Arc<KogwistarBackend> = if let Some(dsn) = &args.postgres_dsn {
        let store = PostgresStore::from_dsn(dsn, "codex").expect("failed to parse PostgreSQL DSN");
        store
            .ensure_schema()
            .await
            .expect("failed to ensure PostgreSQL schema");
        store
            .create_graph_schema(384, GraphTableNames::default())
            .await
            .expect("failed to create PostgreSQL graph schema");
        tracing::info!("using durable PostgreSQL backend for Kogwistar stores");
        Arc::new(KogwistarBackend::Postgres(Box::new(store)))
    } else {
        tracing::info!("using in-memory Kogwistar backend (set --postgres-dsn for durable mode)");
        Arc::new(KogwistarBackend::InMemory(InMemoryStore::default()))
    };

    let auth_manager =
        AuthManager::shared_from_config(&config, /*enable_codex_api_key_env*/ false).await?;
    let local_runtime_paths = ExecServerRuntimeOptions::from_optional_paths(
        config.codex_self_exe.clone(),
        config.codex_linux_sandbox_exe.clone(),
    )?;
    let thread_store: Arc<dyn ThreadStore> = Arc::new(KogwistarThreadStore::new(
        Arc::clone(&backend),
        workspace_id.clone(),
    ));
    let environment_manager = Arc::new(
        EnvironmentManager::from_codex_home(
            config.codex_home.clone(),
            Some(local_runtime_paths),
            config.http_client_factory(),
        )
        .await?,
    );
    let installation_id = resolve_installation_id(&config.codex_home).await?;
    let user_instructions_provider = Arc::new(CodexHomeUserInstructionsProvider::new(
        config.codex_home.clone(),
    ));
    let mut extensions = ExtensionRegistryBuilder::<Config>::new();
    install_image_generation_extension(&mut extensions, auth_manager.clone(), |config: &Config| {
        Some(config.codex_home.clone())
    });
    let startup = codex_core_api::build_startup_models(
        &config,
        Arc::clone(&auth_manager),
        installation_id.clone(),
        Arc::new(ModelCatalogSettings::disk(config.codex_home.to_path_buf())),
    );
    let thread_manager = ThreadManager::new(
        &config,
        startup,
        CodexAppsToolsCache::default(),
        SessionSource::Exec,
        environment_manager,
        Arc::new(extensions.build()),
        user_instructions_provider,
        /*analytics_events_client*/ None,
        Arc::new(KogwistarAttachmentStore::new(
            Arc::clone(&backend),
            workspace_id.clone(),
        )),
        Arc::clone(&thread_store),
        Some(Arc::new(KogwistarAgentGraphStore::new(
            Arc::clone(&backend),
            workspace_id.clone(),
        ))),
        /*attestation_provider*/ None,
        /*external_time_provider*/ None,
    );
    let thread_manager = Arc::new(thread_manager);
    run_memory_startup_pipeline(
        &config,
        &backend,
        &workspace_id,
        &auth_manager,
        &installation_id,
        Arc::clone(&thread_manager),
    )
    .await
    .context("run memory startup pipeline")?;

    let NewThread {
        thread_id, thread, ..
    } = thread_manager
        .start_thread(StartThreadOptions::new(config))
        .await
        .context("start Codex thread")?;

    let thread_id_string = thread_id.to_string();
    let turn_output = run_turn(&thread, &thread_id_string, prompt).await;
    let shutdown_result = thread.shutdown_and_wait().await;
    let history_result = thread_store
        .load_history(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await;
    let _ = thread_manager.remove_thread(&thread_id).await;

    turn_output?;
    let history = history_result?;
    println!("{}", history_summary(thread_id_string, &history));
    shutdown_result.context("shut down Codex thread")?;

    Ok(())
}

/// Mirrors the vendor `DEFAULT_MEMORY_EXTRACTION_PREFERRED_MODEL`.
const DEFAULT_MEMORY_EXTRACTION_MODEL: &str = "gpt-6-luna";
/// Mirrors the vendor `DEFAULT_MEMORY_CONSOLIDATION_PREFERRED_MODEL`.
const DEFAULT_MEMORY_CONSOLIDATION_MODEL: &str = "gpt-6.1-terra";

/// Runs the ADR-002 in-process memory consumers at startup, mirroring the
/// vendor `start_memories_startup_task` gate: ephemeral sessions and a
/// disabled `MemoryTool` feature skip the pipeline, and this binary always
/// runs as a root `exec` source. The pipeline is spawned as a background
/// task and awaited so the outcome is logged before the one-shot process
/// exits. Completions stream through the CODEX-08 auth-bound
/// [`ModelModelProviderClient`] over the configured model provider, so
/// claimed stage-1 jobs produce memories through the vendor `ModelProvider`
/// path instead of failing through the placeholder client.
async fn run_memory_startup_pipeline(
    config: &Config,
    backend: &Arc<KogwistarBackend>,
    workspace_id: &str,
    auth_manager: &Arc<AuthManager>,
    installation_id: &str,
    thread_manager: Arc<ThreadManager>,
) -> anyhow::Result<()> {
    if config.ephemeral || !config.features.enabled(Feature::MemoryTool) {
        return Ok(());
    }
    tracing::info!("memory startup pipeline uses the auth-bound model provider client");
    let provider = create_model_provider(
        config.model_provider.clone(),
        Some(Arc::clone(auth_manager)),
    );
    let completion = Arc::new(ModelModelProviderClient::new(
        provider,
        Some(Arc::clone(auth_manager)),
        installation_id.to_owned(),
        originator().value,
        SessionSource::Exec,
        config.http_client_factory(),
        config.workspace_routing_context(),
    ));
    let memory_root = config
        .codex_home
        .to_path_buf()
        .join(config.memories.version.directory_name());
    let consolidation_model = config
        .memories
        .consolidation_model
        .clone()
        .unwrap_or_else(|| DEFAULT_MEMORY_CONSOLIDATION_MODEL.to_owned());
    let internal_config = build_internal_consolidation_config(
        config,
        &memory_root,
        &consolidation_model,
        &config.memories.consolidation_service_tier,
    )
    .context("build internal consolidation config")?;
    let phase2_agent: Arc<dyn kogwistar_codex::Phase2AgentRunner> =
        Arc::new(InternalConsolidationAgentRunner::new(
            memory_root.clone(),
            Arc::new(ThreadManagerInternalConsolidationThreadRuntime::new(
                thread_manager,
                internal_config,
                &memory_root,
            )),
        ));
    let pipeline = build_memory_startup_pipeline(
        Arc::clone(backend),
        workspace_id.to_owned(),
        memory_root,
        completion,
        Arc::new(StoreRolloutSource::new(
            Arc::clone(backend),
            workspace_id.to_owned(),
        )),
        MemoryConsumerModels {
            extraction: config
                .memories
                .extract_model
                .clone()
                .unwrap_or_else(|| DEFAULT_MEMORY_EXTRACTION_MODEL.to_owned()),
            consolidation: config
                .memories
                .consolidation_model
                .clone()
                .unwrap_or_else(|| DEFAULT_MEMORY_CONSOLIDATION_MODEL.to_owned()),
            version: config.memories.version,
        },
        MemoryStartupParams {
            ephemeral: config.ephemeral,
            memory_tool_enabled: true,
            non_root_agent: false,
            prune_max_unused_days: config.memories.max_unused_days,
            prune_limit: 200,
        },
        MemoryStartupConsumerLimits {
            stage1_max_claimed: config.memories.max_rollouts_per_startup,
            stage1_max_age_days: config.memories.max_rollout_age_days,
            stage1_min_rollout_idle_hours: config.memories.min_rollout_idle_hours,
            stage2_max_raw_memories: config.memories.max_raw_memories_for_consolidation,
            stage2_max_unused_days: config.memories.max_unused_days,
            ..MemoryStartupConsumerLimits::default()
        },
        /*rate_limit_source*/ None,
        config.memories.min_rate_limit_remaining_percent,
        Some(phase2_agent),
    );
    let handle = pipeline.spawn();
    match handle.await {
        Ok(Ok(outcome)) => tracing::info!("memory startup pipeline finished: {outcome:?}"),
        Ok(Err(err)) => tracing::warn!("memory startup pipeline failed: {err:?}"),
        Err(err) => tracing::warn!("memory startup pipeline task failed: {err}"),
    }

    Ok(())
}

async fn new_config(
    model: Option<String>,
    arg0_paths: Arg0DispatchPaths,
) -> anyhow::Result<Config> {
    let codex_home = find_codex_home().context("find Codex home")?;
    let cwd = AbsolutePathBuf::current_dir().context("resolve current directory")?;
    // Resolve auth through the shared bootstrap path so cargo-run builds retain the configured
    // secure store instead of the full Config loader's local-development file-store override.
    let bootstrap = load_config_toml_with_layer_stack(
        codex_home.as_path(),
        Some(&cwd),
        Vec::new(),
        ConfigLoadOptions::default(),
    )
    .await
    .context("load authentication configuration")?;
    let auth_config = bootstrap_auth_config(codex_home.as_path(), &bootstrap)?;
    let requirements = bootstrap.config_layer_stack.requirements();
    let requirements_toml = bootstrap.config_layer_stack.requirements_toml();
    // Preserve auth restrictions for every manager rebuilt from Config without importing
    // execution settings, plugins, or hooks from the bootstrap configuration.
    let config_layer_stack = ConfigLayerStack::new(
        Vec::new(),
        ConfigRequirements {
            allowed_login_methods: requirements.allowed_login_methods.clone(),
            allowed_chatgpt_workspaces: requirements.allowed_chatgpt_workspaces.clone(),
            ..Default::default()
        },
        ConfigRequirementsToml {
            allowed_login_methods: requirements_toml.allowed_login_methods.clone(),
            allowed_chatgpt_workspaces: requirements_toml.allowed_chatgpt_workspaces.clone(),
            ..Default::default()
        },
    )?;
    let mcp_oauth_credentials_store_mode = bootstrap
        .config_toml
        .mcp_oauth_credentials_store
        .unwrap_or_default();
    let respect_system_proxy = resolve_bootstrap_respect_system_proxy(
        &bootstrap.config_toml,
        bootstrap
            .config_layer_stack
            .requirements()
            .feature_requirements
            .as_ref(),
    )?;
    let model_provider_id = bootstrap
        .config_toml
        .model_provider
        .clone()
        .unwrap_or_else(|| OPENAI_PROVIDER_ID.to_string());
    let mut model_providers = built_in_model_providers(/*openai_base_url*/ None);
    model_providers.extend(bootstrap.config_toml.model_providers.clone());
    let model_provider = model_providers
        .get(&model_provider_id)
        .with_context(|| format!("model provider {model_provider_id} should be available"))?
        .clone();
    let model = model.or_else(|| bootstrap.config_toml.model.clone());

    let mut config = Config {
        application_network_policy: Default::default(),
        application_auth_route_config: Some(auth_config.auth_route_config.clone()),
        config_layer_stack,
        plugins: Default::default(),
        startup_warnings: Vec::new(),
        bypass_hook_trust: false,
        model,
        daybreak_enabled: false,
        service_tier: None,
        review_model: None,
        model_context_window: None,
        model_auto_compact_token_limit: None,
        model_auto_compact_token_limit_scope: AutoCompactTokenLimitScope::Total,
        model_post_turn_compact_threshold_percent: 0,
        async_compaction_threshold_percent: 65,
        model_provider_id,
        model_provider,
        guardian_model_provider: None,
        personality: None,
        permissions: Permissions::from_approval_and_profile(
            Constrained::allow_any(AskForApproval::Never),
            Constrained::allow_any(PermissionProfile::read_only()),
        )?,
        explicit_permission_profile_mode: false,
        custom_permission_profiles: Vec::new(),
        approvals_reviewer: ApprovalsReviewer::User,
        requested_approvals_reviewer: None,
        enforce_residency: Constrained::allow_any(/*initial_value*/ None),
        hide_agent_reasoning: false,
        show_raw_agent_reasoning: false,
        base_instructions: None,
        base_instructions_provenance: None,
        developer_instructions: None,
        guardian_policy_revision: 0,
        guardian_policy_config: None,
        guardian_extra_policy: None,
        guardian_policy_template: None,
        guardian_transcript_mode: Default::default(),
        guardian_v3: None,
        guardian_sync_elastic_budget: None,
        guardian_async_elastic_budget: None,
        guardian_conversation_history_prompt: None,
        guardian_conversation_history_max_output_tokens: None,
        guardian_circuit_break_action: Default::default(),
        guardian_review_timeout: Some(std::time::Duration::from_secs(90)),
        include_permissions_instructions: false,
        include_apps_instructions: false,
        include_collaboration_mode_instructions: false,
        include_skill_instructions: false,
        skill_max_context_tokens: None,
        skill_catalog_layout: Default::default(),
        cloud_skill_enabled: false,
        orchestrator_mcp_enabled: false,
        include_environment_context: false,
        include_environment_context_time: true,
        compact_prompt: None,
        notify: None,
        tui_notifications: TuiNotificationSettings::default(),
        animations: true,
        tui_effects: Default::default(),
        tui_rendering: Default::default(),
        show_tooltips: true,
        tui_show_server_version_notice: true,
        tui_auto_recap: true,
        model_availability_nux: ModelAvailabilityNuxConfig::default(),
        tui_fullscreen_transcript: false,
        tui_collapse_turn_details: false,
        tui_sidebar_width_percent: None,
        tui_mouse_scroll_speed: None,
        tui_copy_on_select: Default::default(),
        tui_copy_on_select_clear_selection: false,
        tui_right_click_paste: Default::default(),
        tui_alternate_screen: AltScreenMode::Auto,
        tui_status_line: None,
        tui_status_line_provider: None,
        tui_status_line_use_colors: true,
        tui_terminal_title: None,
        tui_theme: None,
        tui_raw_output_mode: false,
        tui_pet: None,
        tui_pet_anchor: TuiPetAnchor::Composer,
        terminal_resize_reflow: TerminalResizeReflowConfig::default(),
        tui_keymap: TuiKeymap::default(),
        tui_quick_dials: BTreeMap::new(),
        tui_session_picker_view: SessionPickerViewMode::Dense,
        tui_agents_overview_grouping: Default::default(),
        tui_resume_cwd: None,
        tui_vim_mode_default: false,
        tui_question_esc_back: true,
        cwd: cwd.clone(),
        workspace_roots: vec![cwd],
        workspace_roots_explicit: false,
        cli_auth_credentials_store_mode: auth_config.auth_credentials_store_mode,
        mcp_servers: Constrained::allow_any(HashMap::new()),
        mcp_enterprise_managed_auth: None,
        non_prefixed_mcp_tool_servers: None,
        mcp_oauth_credentials_store_mode,
        mcp_oauth_callback_port: None,
        mcp_oauth_callback_url: None,
        mcp_optional_startup_grace: std::time::Duration::from_secs(1),
        model_providers,
        project_doc_max_bytes: 32 * 1024,
        project_doc_fallback_filenames: Vec::new(),
        tool_output_token_limit: None,
        agents_enabled: true,
        agent_max_threads: Some(6),
        agent_default_subagent_model: None,
        agent_default_subagent_reasoning_effort: None,
        agent_interrupt_message_enabled: false,
        agent_max_depth: 1,
        agent_roles: BTreeMap::new(),
        memories: MemoriesConfig::default(),
        sqlite: SqliteConfig::from_sqlite_home_with_nfs_enforcement(
            codex_home.clone(),
            /*enforce_delete_on_nfs*/ false,
        ),
        log_dir: codex_home.join("log").to_path_buf(),
        codex_home,
        history: History::default(),
        rollout_trace_limits: Default::default(),
        ephemeral: false,
        allow_persistent_dynamic_tool_updates: false,
        extra_config: None,
        file_opener: UriBasedFileOpener::VsCode,
        mcp_launch_cwds: Default::default(),
        codex_self_exe: arg0_paths.codex_self_exe,
        codex_linux_sandbox_exe: arg0_paths.codex_linux_sandbox_exe,
        main_execve_wrapper_exe: None,
        zsh_path: None,
        model_reasoning_effort: None,
        plan_mode_reasoning_effort: None,
        model_reasoning_summary: None,
        model_catalog: None,
        model_verbosity: None,
        chatgpt_base_url: auth_config
            .chatgpt_base_url
            .clone()
            .unwrap_or_else(|| "https://chatgpt.com/backend-api/".to_string()),
        chatgpt_base_url_is_explicit: auth_config.chatgpt_base_url.is_some(),
        respect_system_proxy,
        apps_mcp_product_sku: None,
        responses_api_metadata: BTreeMap::new(),
        realtime_audio: RealtimeAudioConfig::default(),
        experimental_realtime_ws_base_url: None,
        experimental_realtime_webrtc_call_base_url: None,
        experimental_realtime_ws_model: None,
        realtime: RealtimeConfig::default(),
        experimental_realtime_ws_backend_prompt: None,
        experimental_realtime_ws_startup_context: None,
        experimental_realtime_start_instructions: None,
        experimental_thread_store: ThreadStoreConfig::Local,
        forced_chatgpt_workspace_id: auth_config.forced_chatgpt_workspace_id.clone(),
        forced_login_method: auth_config.forced_login_method,
        web_search_mode: Constrained::allow_any(WebSearchMode::Disabled),
        web_search_mode_was_explicit: true,
        web_search_config: None,
        use_search_mcp: None,
        experimental_request_user_input_enabled: true,
        update_plan_enabled: true,
        tool_registry: Default::default(),
        response_process_mode: Default::default(),
        code_mode: Default::default(),
        background_terminal_max_timeout: 300_000,
        thread_unload_delay: std::time::Duration::from_secs(/*secs*/ 60),
        ghost_snapshot: GhostSnapshotConfig::default(),
        multi_agent_v2: MultiAgentV2Config::default(),
        spawn_environment_ids: None,
        max_goal_token_budget: None,
        token_budget: None,
        token_budget_startup_config: None,
        rollout_budget: None,
        current_time_reminder: None,
        sleep_tool_mode: Default::default(),
        runtime_auth_mode: Default::default(),
        features: Default::default(),
        prefer_mxc: false,

        runtime_feature_defaults: Default::default(),
        suppress_unstable_features_warning: false,
        active_project: ProjectConfig { trust_level: None },
        notices: Notice::default(),
        check_for_update_on_startup: false,
        disable_paste_burst: false,
        analytics_enabled: Some(false),
        feedback_enabled: false,
        tool_suggest: ToolSuggestConfig::default(),
        otel: OtelConfig::default(),
    };
    config
        .features
        .set(Features::with_defaults())
        .context("configure default features")?;
    // AuthManager and MCP both derive their credential backend from Config.
    config.features.set_enabled(
        Feature::SecretAuthStorage,
        auth_config.keyring_backend_kind == AuthKeyringBackendKind::Secrets,
    )?;
    Ok(config)
}

async fn run_turn(thread: &CodexThread, thread_id: &str, prompt: String) -> anyhow::Result<()> {
    let submission = thread
        .start_turn_if_idle(TurnInputRequest::user_input(vec![UserInput::Text {
            text: prompt,
            text_elements: Vec::new(),
        }]))
        .await
        .context("submit user input")?;
    if let StartIfIdleSubmission::NotSubmitted { reason } = submission {
        bail!("turn input was not submitted: {reason:?}");
    }

    let mut current_turn_id: Option<String> = None;
    let mut stdout = std::io::stdout().lock();
    loop {
        let event = thread.next_event().await.context("read Codex event")?;
        let notification = match &event.msg {
            EventMsg::TurnStarted(event) => {
                current_turn_id = Some(event.turn_id.clone());
                None
            }
            EventMsg::DynamicToolCallResponse(_)
            | EventMsg::McpToolCallBegin(_)
            | EventMsg::McpToolCallEnd(_)
            | EventMsg::CollabAgentSpawnBegin(_)
            | EventMsg::CollabAgentSpawnEnd(_)
            | EventMsg::CollabAgentInteractionBegin(_)
            | EventMsg::CollabAgentInteractionEnd(_)
            | EventMsg::CollabWaitingBegin(_)
            | EventMsg::CollabWaitingEnd(_)
            | EventMsg::CollabCloseBegin(_)
            | EventMsg::CollabCloseEnd(_)
            | EventMsg::CollabResumeBegin(_)
            | EventMsg::CollabResumeEnd(_)
            | EventMsg::SubAgentActivity(_)
            | EventMsg::AgentMessageContentDelta(_)
            | EventMsg::PlanDelta(_)
            | EventMsg::ReasoningContentDelta(_)
            | EventMsg::ReasoningRawContentDelta(_)
            | EventMsg::AgentReasoningSectionBreak(_)
            | EventMsg::ItemStarted(_)
            | EventMsg::ItemCompleted(_)
            | EventMsg::PatchApplyBegin(_)
            | EventMsg::PatchApplyUpdated(_)
            | EventMsg::TerminalInteraction(_)
            | EventMsg::ExecCommandBegin(_)
            | EventMsg::ExecCommandOutputDelta(_)
            | EventMsg::ExecCommandEnd(_) => Some(item_event_to_server_notification(
                event.msg.clone(),
                thread_id,
                current_turn_id
                    .as_deref()
                    .context("mapped notification arrived before turn started")?,
            )),
            _ => None,
        };
        if let Some(notification) = notification {
            serde_json::to_writer(&mut stdout, &notification)
                .context("serialize mapped notification")?;
            stdout
                .write_all(b"\n")
                .context("write notification newline")?;
            stdout.flush().context("flush notification output")?;
        }

        match event.msg {
            EventMsg::TurnComplete(_) => {
                return Ok(());
            }
            EventMsg::Error(event) => {
                bail!(event.message);
            }
            EventMsg::TurnAborted(_) => {
                bail!("turn aborted");
            }
            EventMsg::ExecApprovalRequest(_) => {
                bail!("turn requested exec approval");
            }
            EventMsg::ApplyPatchApprovalRequest(_) => {
                bail!("turn requested patch approval");
            }
            EventMsg::RequestPermissions(_) => {
                bail!("turn requested permissions");
            }
            EventMsg::RequestUserInput(_) => {
                bail!("turn requested user input");
            }
            EventMsg::DynamicToolCallRequest(_) => {
                bail!("turn requested a dynamic tool call");
            }
            _ => {}
        }
    }
}
