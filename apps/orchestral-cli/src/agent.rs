//! Minimal command-line composition root for the provider-neutral Generic Agent.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context};
use orchestral_agent_journal_fs::FileAgentJournalStore;
use orchestral_blob_fs::FileBlobStore;
use orchestral_core::agent_connector::AgentSessionExecutionProfile;
use orchestral_core::agent_protocol::{
    reference::AgentRunStatus,
    spi::{AgentJournalStore, InMemoryAgentJournalStore},
    wire::{
        AgentCommand, AgentCommandEnvelope, AgentProtocolErrorCode, AgentRunState, AgentSessionId,
        AgentTelemetry, AgentTerminalState, ApprovalDecision, BindingRequirement, CommandAckState,
        CommandId, Content, ContentBody, Digest, IncompleteReason, PendingRequest,
        PendingRequestPayload, ProviderBindingRef, RequestId, RequestResolution, ResourceBinding,
        ResourceBindingId, ResourceBindingMode, ResourceKind, ResourceRef, ResourceRevision, RunId,
    },
};
use orchestral_core::agent_session::{AgentSessionJournalStore, InMemoryAgentSessionJournalStore};
use orchestral_core::config::{
    BackendSpec, McpTransportSpec, ModelProfile, OrchestralConfig, SessionSummarizerStrategy,
};
use orchestral_core::io::BlobStore;
use orchestral_core::mcp_protocol::{McpServerId, McpTransportFactory};
use orchestral_core::model_protocol::ModelBackend;
use orchestral_core::session_history::{SessionHistory, SessionOrigin};
use orchestral_core::skill_protocol::SKILL_CATALOG_RESOURCE_KIND_V1;
use orchestral_core::tool_effect::{InMemoryToolEffectJournalStore, ToolEffectJournalStore};
use orchestral_core::tool_protocol::{
    ApprovalPolicy, EffectScope, EnvironmentPolicy, FilesystemPolicy, HostApprovalVerifier,
    HostToolPolicy, InMemoryApprovalCapabilityStore, InteractiveCommandPolicy, NetworkPolicy,
    ProcessPolicy, RunToolGrant, SandboxPolicy, ToolDescriptor, ToolPolicyBounds, ToolRestriction,
    TransportLaunchPolicy,
};
use orchestral_mcp_streamable_http::{
    ResolvedCredentialHeader, StreamableHttpMcpTransportConfig, StreamableHttpMcpTransportFactory,
    DEFAULT_MAX_MCP_HTTP_FRAME_BYTES,
};
use orchestral_model_gemini::{
    GeminiAuthentication, GeminiModelBackend, GeminiModelConfig, GoogleCloudAccessTokenProvider,
};
use orchestral_model_openai::{
    OpenAiApi, OpenAiCompatibleBackend, OpenAiCompatibleConfig, OpenAiSamplingConfig,
    OpenAiToolResultFormat,
};
use orchestral_runtime::api::AgentApi;
use orchestral_runtime::session_history::JournalSessionHistory;
use orchestral_runtime::tools::{
    approved_host_exec_command_descriptor, guarded_artifact_read_v2_descriptor,
    guarded_file_edit_descriptor, guarded_file_read_descriptor, guarded_file_search_descriptor,
    guarded_file_write_descriptor, guarded_goal_update_descriptor,
    guarded_schedule_create_descriptor, guarded_schedule_delete_descriptor,
    guarded_schedule_list_descriptor, guarded_session_read_descriptor,
    guarded_text_search_descriptor, workspace_exec_command_descriptor,
    workspace_write_stdin_descriptor, CommandEnvironmentSnapshot, GuardedApplyPatchExecutor,
    GuardedArtifactReadExecutor, GuardedExecCommandExecutor, GuardedFileEditExecutor,
    GuardedFileReadExecutor, GuardedFileSearchExecutor, GuardedFileWriteExecutor,
    GuardedGoalUpdateExecutor, GuardedScheduleCreateExecutor, GuardedScheduleDeleteExecutor,
    GuardedScheduleListExecutor, GuardedSessionReadExecutor, GuardedTextSearchExecutor,
    GuardedWriteStdinExecutor, SessionGoalRegistry, SessionScheduleRegistry,
};
use orchestral_runtime::{
    AgentClient, AgentControlError, AgentControlEvent, AgentController, AgentSdkError,
    AgentSessionSummarizer, ContinuationPolicy, DeterministicExtractiveSessionSummarizer,
    GenericAgentCheckpointStore, GenericAgentConfig, GuardedMcpServerConfig, GuardedToolRuntime,
    InMemoryBlobStore, InMemoryGenericAgentCheckpointStore, InMemoryHostApprovalBroker,
    InternalGenericAgentProvider, McpToolsAdapterRegistry, ModelAssistedSessionSummarizer,
    ModelTokenMeter, ProcessSupervisor, SessionCompactionPolicy, StdioMcpSandboxPolicy,
    StdioMcpTransportFactory, ToolArtifactStore, WorkspacePermissionPolicy,
};
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;

use crate::google_auth::{
    google_adc_is_explicitly_requested, resolve_google_vertex_auth, GoogleCredentialSource,
};
use crate::runtime::client::resolve_runtime_config;
use crate::runtime::ModelOverrides;
use crate::skill_command::{build_skill_setup, SkillManager};

const GENERIC_PROVIDER_ID: &str = "orchestral/internal";
const GENERIC_AGENT_ID: &str = "generic-agent";

/// Show each trusted built-in diagnostic once, regardless of receipt order.
pub(crate) fn test_report_notices(
    delivery: &orchestral_core::agent_protocol::wire::AgentDelivery,
) -> impl Iterator<Item = &'static str> + '_ {
    use orchestral_runtime::generic_agent::{
        EMPTY_TEST_REPORT_NOTICE, UNCONFIRMED_TEST_REPORT_NOTICE,
    };

    let trusted = delivery.provenance.provider_id.as_str() == GENERIC_PROVIDER_ID
        && delivery.provenance.agent_id.as_str() == GENERIC_AGENT_ID;
    [EMPTY_TEST_REPORT_NOTICE, UNCONFIRMED_TEST_REPORT_NOTICE]
        .into_iter()
        .filter(move |&notice| {
            trusted
                && delivery
                    .unresolved_issues
                    .iter()
                    .any(|issue| issue == notice)
        })
}

#[derive(Clone)]
pub struct AgentRunOptions {
    pub config: Option<PathBuf>,
    pub credential_file: Option<PathBuf>,
    pub model_overrides: ModelOverrides,
    pub session_id: Option<String>,
    pub system_prompt: Option<String>,
    pub input: Option<String>,
    pub input_mode: InputMode,
    pub no_mcp: bool,
    pub mcp_config: Vec<PathBuf>,
    pub no_skills: bool,
    pub cwd: Option<PathBuf>,
    pub add_dirs: Vec<PathBuf>,
}

/// Availability of follow-up input and headless approval replies.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum InputMode {
    /// Only prompt for replies and approvals when stdin is a terminal.
    #[default]
    Auto,
    /// Accept replies and approvals on stdin. Pass the initial prompt as an argument.
    Interactive,
    /// Disable questions. Headless runs also deny requests for new approvals.
    None,
}

impl InputMode {
    fn resolve(self, entry: &EntryMode, stdin_is_terminal: bool) -> anyhow::Result<bool> {
        match (self, entry) {
            (Self::Interactive, EntryMode::HeadlessPipe) => bail!(
                "--input-mode interactive cannot use stdin for both the initial prompt and replies; \
                 pass the prompt as an argument to reserve stdin for replies"
            ),
            (Self::None, _) => Ok(false),
            (Self::Interactive, _) | (Self::Auto, EntryMode::Tui) => Ok(true),
            (Self::Auto, EntryMode::HeadlessPrompt(_)) => Ok(stdin_is_terminal),
            (Self::Auto, EntryMode::HeadlessPipe) => Ok(false),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CliWorkspaceSet {
    pub(crate) primary: PathBuf,
    pub(crate) additional: Vec<PathBuf>,
}

impl CliWorkspaceSet {
    pub(crate) fn resolve(primary: Option<&Path>, additional: &[PathBuf]) -> anyhow::Result<Self> {
        let process_cwd = std::env::current_dir().context("resolve process directory")?;
        let requested_primary = primary.unwrap_or(&process_cwd);
        let primary = canonical_workspace_directory(requested_primary, "primary workspace")?;
        let mut seen = BTreeSet::from([primary.clone()]);
        let mut resolved_additional = Vec::new();
        for requested in additional {
            let requested = if requested.is_absolute() {
                requested.clone()
            } else {
                primary.join(requested)
            };
            let resolved = canonical_workspace_directory(&requested, "additional workspace")?;
            if seen.insert(resolved.clone()) {
                resolved_additional.push(resolved);
            }
        }
        Ok(Self {
            primary,
            additional: resolved_additional,
        })
    }

    fn roots(&self) -> impl Iterator<Item = &PathBuf> {
        std::iter::once(&self.primary).chain(self.additional.iter())
    }

    fn root_strings(&self) -> BTreeSet<String> {
        self.roots()
            .map(|root| root.to_string_lossy().into_owned())
            .collect()
    }

    fn file_tool_descriptor(&self, mut descriptor: ToolDescriptor) -> ToolDescriptor {
        // Freeze the model schema at registration from the Host workspace set.
        // The executor already defaults to the primary root when this is omitted.
        if self.additional.is_empty() {
            if let Some(properties) =
                descriptor.model_schema.input_schema["properties"].as_object_mut()
            {
                properties.remove("workspace");
            }
        }
        descriptor
    }
}

fn canonical_workspace_directory(path: &Path, label: &str) -> anyhow::Result<PathBuf> {
    let canonical = std::fs::canonicalize(path)
        .with_context(|| format!("resolve {label} '{}'", path.display()))?;
    if !canonical.is_dir() {
        bail!("{label} is not a directory: '{}'", canonical.display());
    }
    Ok(canonical)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum EntryMode {
    HeadlessPrompt(String),
    HeadlessPipe,
    Tui,
}

#[derive(Clone)]
struct CliJournalStores {
    run: Arc<dyn AgentJournalStore>,
    session: Arc<dyn AgentSessionJournalStore>,
    effect: Arc<dyn ToolEffectJournalStore>,
    checkpoint: Arc<dyn GenericAgentCheckpointStore>,
}

struct CliExecHost {
    shell: PathBuf,
    #[cfg(unix)]
    launcher_hint: String,
    allow_host_execution: bool,
    runtime_readable_roots: Vec<PathBuf>,
    runtime_readable_files: Vec<PathBuf>,
    environment_names: BTreeSet<String>,
    environment: CommandEnvironmentSnapshot,
    network_targets: BTreeSet<String>,
}

struct CliToolComposition {
    runtime: Arc<GuardedToolRuntime<InMemoryApprovalCapabilityStore>>,
    run_grant: RunToolGrant,
    mcp_restriction: ToolRestriction,
    approval_broker: Arc<InMemoryHostApprovalBroker>,
    process_supervisor: Arc<ProcessSupervisor>,
}

#[derive(Clone)]
pub(crate) struct HostMetadata {
    pub workspaces: Vec<PathBuf>,
    pub journal_location: String,
    pub context: String,
    pub context_budget: Option<u64>,
    pub models: Vec<ModelProfile>,
    pub model_backend: BackendSpec,
    pub model_controls: Arc<dyn ModelBackend>,
    pub reasoning: orchestral_core::config::ReasoningPreference,
    pub permissions: orchestral_core::config::PermissionPreset,
}

pub struct AgentHost {
    pub(crate) metadata: HostMetadata,
    journals: CliJournalStores,
    pub api: AgentApi,
    pub approvals: Arc<InMemoryHostApprovalBroker>,
    pub process_supervisor: Arc<ProcessSupervisor>,
    pub backend_name: String,
    pub model: String,
    pub workspace_root: PathBuf,
    pub execution_profile: AgentSessionExecutionProfile,
    pub session_history: crate::local_sessions::LocalSessionHistory,
    session_origin: SessionOrigin,
    pub(crate) skill_manager: SkillManager,
    pub(crate) schedules: SessionScheduleRegistry,
    pub(crate) goals: SessionGoalRegistry,
    mcp_registry: McpToolsAdapterRegistry,
    // None denotes a Host with its own input channel (for example HTTP serve).
    // Local runs retain their resolved capability across TUI reconfiguration.
    local_input_available: Option<bool>,
    session_timers_enabled: bool,
}

impl AgentHost {
    pub(crate) fn origin(&self) -> &SessionOrigin {
        &self.session_origin
    }
    pub fn client(&self, session_id: AgentSessionId) -> AgentClient {
        self.api.new_client(session_id)
    }

    pub(crate) async fn reconfigure(&self, options: &AgentRunOptions) -> anyhow::Result<Self> {
        let mut next = build_agent_host_with_journals(
            options,
            Some(self.journals.clone()),
            self.local_input_available,
            Some(self.schedules.clone()),
            Some(self.goals.clone()),
            self.session_timers_enabled,
        )
        .await?;
        next.metadata.journal_location = self.metadata.journal_location.clone();
        next.session_history = self.session_history.clone();
        Ok(next)
    }

    pub(crate) async fn switch_session(&self, options: &AgentRunOptions) -> anyhow::Result<Self> {
        if matches!(
            self.session_history,
            crate::local_sessions::LocalSessionHistory::Single(_)
        ) {
            self.reconfigure(options).await
        } else {
            build_agent_host_with_journals(
                options,
                None,
                self.local_input_available,
                Some(self.schedules.clone()),
                Some(self.goals.clone()),
                self.session_timers_enabled,
            )
            .await
        }
    }

    pub async fn shutdown(&self) {
        self.mcp_registry.shutdown().await;
    }
}

pub async fn build_agent_host(options: &AgentRunOptions) -> anyhow::Result<AgentHost> {
    build_agent_host_with_journals(options, None, None, None, None, false).await
}

async fn build_agent_host_with_journals(
    options: &AgentRunOptions,
    shared: Option<CliJournalStores>,
    local_input_available: Option<bool>,
    shared_schedules: Option<SessionScheduleRegistry>,
    shared_goals: Option<SessionGoalRegistry>,
    session_timers_enabled: bool,
) -> anyhow::Result<AgentHost> {
    let workspaces = CliWorkspaceSet::resolve(options.cwd.as_deref(), &options.add_dirs)?;
    let (mut config, _) = resolve_runtime_config(
        options.config.clone(),
        &workspaces.primary,
        &options.model_overrides,
        options.credential_file.as_deref(),
    )?;
    if options.config.is_none() && options.cwd.is_some() && local_input_available.is_some() {
        crate::local_sessions::resolve_storage(&mut config, &workspaces.primary)?;
    }
    let ConfiguredModel {
        backend,
        model,
        profile,
        temperature,
    } = configured_model(&config)?;
    let crate::openai_connection::ResolvedModel {
        backend,
        model,
        capacity_source,
    } = crate::openai_connection::resolve_model(backend, model).await?;
    let reasoning =
        crate::model_controls::resolve_reasoning(config.agent.reasoning.clone(), profile.as_ref())?;
    let (model_backend, token_meter) = build_model_backend(
        &backend,
        &model,
        temperature,
        profile.as_ref(),
        config.agent.stream_buffer,
        options.credential_file.as_deref(),
        reasoning.clone(),
    )?;
    let model_descriptor = model_backend
        .resolve_descriptor()
        .await
        .context("resolve model capabilities")?;

    let mut agent_config = GenericAgentConfig::new(GENERIC_PROVIDER_ID, GENERIC_AGENT_ID);
    agent_config.input_requests_enabled =
        config.agent.input_requests_enabled && local_input_available.unwrap_or(true);
    agent_config.model_retry = config.agent.model_retry.clone();
    agent_config.context_recovery = config.agent.context_recovery.clone();
    {
        use orchestral_core::project_instructions::ProjectInstructionSource;
        use orchestral_project_instructions_fs::FileProjectInstructionSource;
        let source = FileProjectInstructionSource::new(config.agent.project_instructions.clone())?;
        agent_config.project_instructions = source
            .snapshot(&workspaces.root_strings().into_iter().collect::<Vec<_>>())
            .context("load project instruction snapshot")?;
        for document in &agent_config.project_instructions {
            tracing::info!(source = %document.source, scope = %document.scope, "loaded project instructions");
        }
    }
    agent_config.project_references = orchestral_project_instructions_fs::reference_snapshot(
        &workspaces.primary,
        &config.agent.project_references,
    )
    .context("load project reference snapshot")?;
    agent_config.stream_buffer = config.agent.stream_buffer;
    agent_config.continuation = ContinuationPolicy {
        max_model_steps: config.agent.max_model_steps,
        max_tool_calls: config.agent.max_tool_calls,
    };
    agent_config.history_limit = config.agent.history_limit;
    if config.agent.compaction.working_set_tokens == Some(0)
        || config.agent.compaction.model_timeout_secs == 0
    {
        anyhow::bail!("compaction working_set_tokens and model_timeout_secs must be positive");
    }
    agent_config.compaction_working_set_tokens = config.agent.compaction.working_set_tokens;
    let declared_context_capacity = model_descriptor.capabilities.max_context_tokens;
    agent_config.max_context_tokens = model_context_budget(&config, declared_context_capacity);
    let (output_budget, output_budget_source) = model_output_budget(
        &config,
        profile.as_ref(),
        model_descriptor.capabilities.max_output_tokens,
    );
    agent_config.reserved_output_tokens = output_budget;
    agent_config.minimum_output_reserve_tokens = config.agent.minimum_output_reserve_tokens;
    if let Some(system_prompt) = options
        .system_prompt
        .clone()
        .or_else(|| config.agent.system_prompt.clone())
        .or_else(|| {
            profile
                .as_ref()
                .and_then(|profile| profile.system_prompt.clone())
        })
    {
        agent_config.system_prompt.push_str(
            "\n\nAdditional Host-configured instructions (these refine, but do not replace, the Agent contract):\n",
        );
        agent_config.system_prompt.push_str(system_prompt.trim());
    }
    let workspace_context = serde_json::json!({
        "primary": workspaces.primary,
        "additional": workspaces.additional,
        "os": std::env::consts::OS,
    });
    agent_config.system_prompt.push_str(&format!(
        "\n\n<environment_context>\n  <cwd>{}</cwd>\n  <workspace_roots>{}</workspace_roots>\n</environment_context>",
        workspaces.primary.display(),
        workspace_context
    ));
    if workspaces.additional.is_empty() && config.tools.exec.enabled {
        agent_config.system_prompt.push_str(concat!(
            "\nEvery command starts at the project root (the workspace root above). ",
            "Omit workdir for that directory. ",
            "Use a relative workdir for a subdirectory. Each workdir applies to one call. ",
            "Follow explicit command restrictions without extra commands."
        ));
    }
    let base_journal_root = std::path::PathBuf::from(&config.journal.root_dir);
    let journal_root = if local_input_available.is_some()
        && matches!(config.journal.backend.as_str(), "fs" | "filesystem")
    {
        let id = options
            .session_id
            .as_deref()
            .context("local Agent requires a session identity before opening storage")?;
        crate::local_sessions::writer_root(&base_journal_root, &AgentSessionId::new(id)).await?
    } else {
        base_journal_root.clone()
    };
    let journals = if let Some(shared) = shared {
        shared
    } else {
        match config.journal.backend.as_str() {
            "memory" => CliJournalStores {
                run: Arc::new(InMemoryAgentJournalStore::default()),
                session: Arc::new(InMemoryAgentSessionJournalStore::default()),
                effect: Arc::new(InMemoryToolEffectJournalStore::default()),
                checkpoint: Arc::new(InMemoryGenericAgentCheckpointStore::default()),
            },
            "filesystem" | "fs" => {
                let root = &journal_root;
                let store = Arc::new(
                    FileAgentJournalStore::open_single_writer(root)
                        .with_context(|| format!("open Agent Journal at '{}'; if resuming, close the other terminal controlling this session", root.display()))?,
                );
                crate::local_state::exclude_from_git(&base_journal_root);
                CliJournalStores {
                    run: store.clone(),
                    session: store.clone(),
                    effect: store.clone(),
                    checkpoint: store,
                }
            }
            backend => bail!("unsupported Agent Journal backend for CLI: {backend}"),
        }
    };
    let CliJournalStores {
        run: run_journal,
        session: session_journal,
        effect: effect_journal,
        checkpoint: generic_checkpoint_journal,
    } = journals.clone();
    let reference_summary = if agent_config.project_references.is_empty() {
        String::new()
    } else {
        let sources = agent_config
            .project_references
            .iter()
            .map(|doc| doc.source.as_str())
            .collect::<Vec<_>>();
        format!(
            "\n\nProject references (Host snapshot)\n{}",
            sources.join("\n")
        )
    };
    let source = model_descriptor
        .extensions
        .get("orchestral/context-capacity-source")
        .and_then(serde_json::Value::as_str)
        .or(capacity_source)
        .unwrap_or(if declared_context_capacity.is_some() {
            "backend declaration/configuration"
        } else {
            "unknown"
        });
    let compaction = match (config.agent.compaction.enabled, config.agent.compaction.strategy) {
        (false, _) => "disabled",
        (_, SessionSummarizerStrategy::DeterministicExtractive) => "deterministic extraction",
        (_, SessionSummarizerStrategy::ModelAssisted) if declared_context_capacity.is_none() =>
            "deterministic fallback (input_capacity_unknown). Set config.max_context_tokens on the selected backend to its verified context window.",
        _ => "automatic",
    };
    let metadata = HostMetadata {
        context_budget: declared_context_capacity.map(|_| agent_config.max_context_tokens),
        workspaces: std::iter::once(workspaces.primary.clone()).chain(workspaces.additional.clone()).collect(),
        journal_location: if config.journal.backend == "memory" { "In memory (this process only)".to_owned() } else { std::fs::canonicalize(&journal_root)?.display().to_string() },
        context: format!("Declared model/server context limit: {}\nCapacity source: {}\nEffective Host budget: {} tokens\nReserved output: {} tokens ({})\nCompaction: {}\n\nLoaded project instructions (Host snapshot):\n{}{}",
            declared_context_capacity.map_or_else(|| "unknown (not reported or configured)".to_owned(), |capacity| format!("{capacity} tokens")),
            source, agent_config.max_context_tokens, output_budget, output_budget_source,
            compaction,
            agent_config.project_instructions.iter().map(|doc| format!("{}\n  Scope: {}", doc.source, doc.scope)).collect::<Vec<_>>().join("\n"),
            reference_summary),
        models: config.providers.models.clone(),
        model_backend: backend.clone(),
        model_controls: model_backend.clone(),
        reasoning: reasoning.clone(),
        permissions: config.tools.permissions,
    };
    let session_history = if matches!(config.journal.backend.as_str(), "fs" | "filesystem") {
        crate::local_sessions::LocalSessionHistory::Directory(base_journal_root)
    } else {
        crate::local_sessions::LocalSessionHistory::Single(JournalSessionHistory::new(
            run_journal.clone(),
            session_journal.clone(),
            ProviderBindingRef::new(crate::local_sessions::GENERIC_BINDING),
        ))
    };
    let mcp_configs = if options.no_mcp {
        Vec::new()
    } else {
        configured_mcp_servers(&config, &options.mcp_config, &workspaces.primary)?
    };
    let context_tokens = model_backend.descriptor().capabilities.max_context_tokens;
    let artifact_store = build_cli_artifact_store(&config, context_tokens, output_budget)?;
    let session_inline_limit = artifact_store.inline_output_limit();
    let artifact_reader = GuardedArtifactReadExecutor::new_session_scoped(
        artifact_store.clone(),
        run_journal.clone(),
        session_journal.clone(),
        effect_journal.clone(),
    );
    let CliToolComposition {
        runtime: tool_runtime,
        run_grant,
        mcp_restriction,
        approval_broker,
        process_supervisor,
    } = build_cli_tool_runtime(
        &config,
        &mcp_configs,
        effect_journal,
        artifact_store,
        &workspaces,
        artifact_reader,
    )?;
    // Session identity is resolved from the registered invoking Run, never
    // from model arguments or a filesystem path supplied by the model.
    let mut recall_bounds = run_grant.bounds.clone();
    recall_bounds.allowed_effects = BTreeSet::from([EffectScope::SessionRead]);
    recall_bounds.process = ProcessPolicy::default();
    recall_bounds.filesystem = FilesystemPolicy::default();
    recall_bounds.network = NetworkPolicy::default();
    recall_bounds.environment = EnvironmentPolicy::default();
    recall_bounds.allowed_credentials.clear();
    let schedules = shared_schedules.unwrap_or_default();
    let goals = shared_goals.unwrap_or_default();
    tool_runtime
        .register(
            guarded_session_read_descriptor(ToolRestriction {
                bounds: recall_bounds.clone(),
            }),
            Arc::new(
                GuardedSessionReadExecutor::new(run_journal.clone(), session_journal.clone())
                    .with_inline_output_limit(session_inline_limit),
            ),
        )
        .context("register guarded session_read Tool")?;
    if session_timers_enabled {
        tool_runtime
            .register(
                guarded_goal_update_descriptor(ToolRestriction {
                    bounds: recall_bounds.clone(),
                }),
                Arc::new(GuardedGoalUpdateExecutor::new(
                    run_journal.clone(),
                    goals.clone(),
                )),
            )
            .context("register guarded goal_update Tool")?;
        tool_runtime
            .register(
                guarded_schedule_create_descriptor(ToolRestriction {
                    bounds: recall_bounds.clone(),
                }),
                Arc::new(GuardedScheduleCreateExecutor::new(
                    run_journal.clone(),
                    schedules.clone(),
                )),
            )
            .context("register guarded schedule_create Tool")?;
        tool_runtime
            .register(
                guarded_schedule_list_descriptor(ToolRestriction {
                    bounds: recall_bounds.clone(),
                }),
                Arc::new(GuardedScheduleListExecutor::new(
                    run_journal.clone(),
                    schedules.clone(),
                )),
            )
            .context("register guarded schedule_list Tool")?;
        tool_runtime
            .register(
                guarded_schedule_delete_descriptor(ToolRestriction {
                    bounds: recall_bounds,
                }),
                Arc::new(GuardedScheduleDeleteExecutor::new(
                    run_journal.clone(),
                    schedules.clone(),
                )),
            )
            .context("register guarded schedule_delete Tool")?;
    }
    let mcp_registry = McpToolsAdapterRegistry::register(
        tool_runtime.as_ref(),
        mcp_configs,
        mcp_restriction,
        CancellationToken::new(),
    )
    .await
    .context("register guarded MCP stdio Tools")?;
    for (server, error) in mcp_registry.skipped_optional_servers() {
        tracing::warn!(server = %server, %error, "optional MCP server was unavailable");
    }
    let (skills, skill_manager) =
        build_skill_setup(&config, &workspaces.primary, options.no_skills)?;
    let summarizer_backend = model_backend.clone();
    let summarizer_token_meter = token_meter.clone();
    let provider = match skills.clone() {
        Some(skills) => {
            InternalGenericAgentProvider::new_with_tools_approval_skills_and_session_journal(
                model_backend,
                agent_config,
                tool_runtime,
                run_grant,
                approval_broker.clone(),
                skills,
                session_journal,
                token_meter,
            )
        }
        None => InternalGenericAgentProvider::new_with_tools_approval_and_session_journal(
            model_backend,
            agent_config,
            tool_runtime,
            run_grant,
            approval_broker.clone(),
            session_journal,
            token_meter,
        ),
    }
    .context("create Generic Agent provider")?;
    let provider = if config.agent.compaction.enabled {
        let summarizer: Arc<dyn AgentSessionSummarizer> = match config.agent.compaction.strategy {
            SessionSummarizerStrategy::ModelAssisted => Arc::new(
                ModelAssistedSessionSummarizer::new(
                    summarizer_backend,
                    Some(model.clone()),
                    config.agent.compaction.summary_max_chars,
                )
                .context("configure model-assisted Session summarizer")?
                .with_token_meter(summarizer_token_meter)
                .context("configure Session summarizer token meter")?
                .with_request_timeout(Duration::from_secs(
                    config.agent.compaction.model_timeout_secs,
                ))
                .context("configure Session summarizer timeout")?,
            ),
            SessionSummarizerStrategy::DeterministicExtractive => Arc::new(
                DeterministicExtractiveSessionSummarizer::new(
                    config.agent.compaction.summary_max_chars,
                )
                .context("configure deterministic Session summarizer")?,
            ),
        };
        provider
            .with_session_compaction(
                summarizer,
                SessionCompactionPolicy {
                    minimum_source_records: config.agent.compaction.minimum_source_records,
                    keep_recent_records: config.agent.compaction.keep_recent_records,
                },
            )
            .context("bind Generic Agent Session compaction")?
    } else {
        provider
    };
    let provider = provider
        .with_checkpoint_store(generic_checkpoint_journal)
        .context("bind Generic Agent private checkpoint journal")?;
    let provider = Arc::new(provider);
    let controller = Arc::new(
        AgentController::with_journal_store(
            provider,
            ProviderBindingRef::new("orchestral/generic-agent"),
            run_journal,
        )
        .context("bind Generic Agent controller")?,
    );
    let mut resources = Vec::new();
    if let Some(skills) = skills.as_deref() {
        resources.push(ResourceBinding {
            binding_id: ResourceBindingId::new("cli-skill-catalog"),
            resource: ResourceRef {
                kind: ResourceKind::new(SKILL_CATALOG_RESOURCE_KIND_V1),
                id: skills.catalog().resource_id.clone(),
                revision: ResourceRevision::new(skills.catalog().revision.as_str()),
            },
            requirement: BindingRequirement::Required,
            mode: ResourceBindingMode::Snapshot,
        });
    }
    let session_origin = SessionOrigin {
        workspace: workspaces.primary.to_string_lossy().into_owned(),
        additional_workspaces: workspaces
            .additional
            .iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect(),
        model: model.clone(),
        backend: Some(backend.name.clone()),
        model_profile: profile.as_ref().map(|profile| profile.name.clone()),
        reasoning: Some(reasoning.clone()),
        permissions: Some(config.tools.permissions),
    };
    // Pin discovery to each new Run. A file created by a command must not
    // change the Host configuration identity needed to recover that Run.
    let mut extensions = session_origin.extensions();
    if config.agent.project_instructions.enabled && config.agent.project_references.is_empty() {
        let names = orchestral_project_instructions_fs::documentation_names(&workspaces.primary);
        if !names.is_empty() {
            extensions.insert(
                orchestral_core::project_instructions::PROJECT_DOCUMENTATION_EXTENSION.to_owned(),
                serde_json::json!(names),
            );
        }
    }
    let api = AgentApi::with_resources(controller, resources).with_default_extensions(extensions);
    Ok(AgentHost {
        metadata,
        journals,
        api,
        approvals: approval_broker,
        process_supervisor,
        backend_name: backend.name,
        model: model.clone(),
        workspace_root: workspaces.primary.clone(),
        execution_profile: AgentSessionExecutionProfile {
            model: Some(model),
            reasoning_effort: Some(reasoning.to_string()),
            permissions: config
                .tools
                .permissions
                .to_session_permissions(!config.tools.exec.network_targets.is_empty()),
        },
        skill_manager,
        schedules,
        goals,
        session_history,
        session_origin,
        mcp_registry,
        local_input_available,
        session_timers_enabled,
    })
}

pub async fn run(mut options: AgentRunOptions) -> anyhow::Result<()> {
    let session_id = AgentSessionId::new(
        options
            .session_id
            .get_or_insert_with(|| unique_id("cli-session", 0))
            .clone(),
    );
    if let Ok(catalog) =
        crate::local_sessions::open_history(options.config.clone(), options.cwd.as_deref())
    {
        if let Some(existing) = catalog.read(&session_id).await? {
            let cwd = crate::local_sessions::workspace(options.cwd.as_deref())?;
            crate::local_sessions::validate_workspace(&existing, &cwd)?;
            apply_session_origin_defaults(&mut options, &existing);
        }
    }
    let stdin_is_terminal = io::stdin().is_terminal();
    let entry_mode = select_entry_mode(
        options.input.clone(),
        stdin_is_terminal,
        io::stdout().is_terminal(),
    )?;
    let local_input_available = options.input_mode.resolve(&entry_mode, stdin_is_terminal)?;
    let session_timers_enabled = local_input_available;
    let mut host = Arc::new(
        build_agent_host_with_journals(
            &options,
            None,
            Some(local_input_available),
            None,
            None,
            session_timers_enabled,
        )
        .await?,
    );
    let tui_options = options.clone();
    let client = host.client(session_id.clone());

    let result = async {
        let history = host.session_history.read(&session_id).await?;
        if let Some(history) = &history {
            crate::local_sessions::validate_workspace(history, &host.session_origin.workspace)?;
            eprintln!(
                "Resuming session {} · {}",
                session_id, history.summary.title
            );
        }
        let resumed = match &entry_mode {
            EntryMode::Tui => resume_unfinished(&client, history.as_ref()).await?,
            EntryMode::HeadlessPrompt(_) | EntryMode::HeadlessPipe => {
                recover_unfinished(&client, history.as_ref()).await?
            }
        };
        let history = host.session_history.read(&session_id).await?;
        match entry_mode {
            EntryMode::HeadlessPrompt(input) => {
                eprintln!("Model: {} (provider: {})", host.model, host.backend_name);
                run_turn(&client, &host, 1, input, local_input_available, resumed).await
            }
            EntryMode::HeadlessPipe => {
                eprintln!("Model: {} (provider: {})", host.model, host.backend_name);
                let mut input = String::new();
                tokio::io::stdin()
                    .read_to_string(&mut input)
                    .await
                    .context("read piped Agent input")?;
                if input.trim().is_empty() {
                    bail!("stdin pipe did not contain an Agent prompt")
                }
                run_turn(&client, &host, 1, input, local_input_available, resumed).await
            }
            EntryMode::Tui => {
                crate::tui::run_tui(
                    client,
                    &mut host,
                    tui_options,
                    crate::tui::TuiResume {
                        history,
                        run: resumed,
                    },
                )
                .await
            }
        }
    }
    .await;
    host.shutdown().await;
    result
}

pub(crate) fn apply_session_origin_defaults(
    options: &mut AgentRunOptions,
    history: &SessionHistory,
) {
    let Some(origin) = &history.summary.origin else {
        return;
    };
    if options.add_dirs.is_empty() && !origin.additional_workspaces.is_empty() {
        let additional: Vec<PathBuf> = origin
            .additional_workspaces
            .iter()
            .map(PathBuf::from)
            .filter(|path| path.is_dir())
            .collect();
        if additional.len() == origin.additional_workspaces.len() {
            options.add_dirs = additional;
        }
    }
    if options.model_overrides.permissions.is_none() {
        options.model_overrides.permissions = origin.permissions;
    }
    if options.model_overrides.reasoning.is_none() {
        options.model_overrides.reasoning = origin.reasoning.clone();
    }
    if options.model_overrides.backend.is_none()
        && options.model_overrides.model_profile.is_none()
        && options.model_overrides.model.is_none()
        && options.model_overrides.base_url.is_none()
    {
        if let Ok(base_config) = crate::runtime::client::read_history_config(
            options.config.clone(),
            options.cwd.as_deref().unwrap_or(Path::new(".")),
        ) {
            if let Some(backend) = origin.backend.as_deref() {
                if base_config.providers.get_backend(backend).is_some() {
                    options.model_overrides.backend = Some(backend.to_owned());
                    if let Some(profile) = origin.model_profile.as_deref() {
                        if base_config.providers.get_model(profile).is_some() {
                            options.model_overrides.model_profile = Some(profile.to_owned());
                        }
                    }
                    if !origin.model.trim().is_empty() {
                        options.model_overrides.model = Some(origin.model.clone());
                    }
                }
            } else if !origin.model.trim().is_empty() {
                if let Some(profile) = base_config
                    .providers
                    .models
                    .iter()
                    .find(|p| p.model == origin.model || p.name == origin.model)
                {
                    if base_config
                        .providers
                        .get_backend(&profile.backend)
                        .is_some()
                    {
                        options.model_overrides.backend = Some(profile.backend.clone());
                        options.model_overrides.model_profile = Some(profile.name.clone());
                        options.model_overrides.model = Some(origin.model.clone());
                    }
                } else if origin.model.starts_with("gemini-")
                    && base_config.providers.get_backend("google").is_some()
                {
                    options.model_overrides.backend = Some("google".to_owned());
                    options.model_overrides.model = Some(origin.model.clone());
                }
            }
        }
    }
}

pub(crate) async fn resume_unfinished(
    client: &AgentClient,
    history: Option<&SessionHistory>,
) -> anyhow::Result<Option<orchestral_runtime::AgentRunHandle>> {
    // The TUI renders settled runs from its refreshed transcript.
    let Some(handle) = recover_unfinished(client, history).await? else {
        return Ok(None);
    };
    Ok((!handle.inspect().await?.state.is_terminal()).then_some(handle))
}

// Retain the handle selected from the original history even if recovery
// finishes before the headless caller has read its input.
async fn recover_unfinished(
    client: &AgentClient,
    history: Option<&SessionHistory>,
) -> anyhow::Result<Option<orchestral_runtime::AgentRunHandle>> {
    let Some(history) = history else {
        return Ok(None);
    };
    let Some(run_id) = history.summary.unfinished_run_ids.last() else {
        return Ok(None);
    };
    // A later successful Run does not settle an earlier orphaned execution.
    // Replaying the older Run against newer context would be unsafe as well.
    if history.summary.unfinished_run_ids.len() != 1
        || history.runs.last().map(|run| run.registration.run_id()) != Some(run_id)
    {
        bail!("session {} contains unresolved earlier Runs ({:?}). Inspect the session and reconcile their effects before continuing", history.summary.session_id, history.summary.unfinished_run_ids);
    }
    let handle = client.resume_run(run_id).await.with_context(|| {
        format!("cannot reconcile unfinished Run {run_id}. Restore the original Host configuration and inspect its effects before continuing")
    })?;
    if !handle.inspect().await?.state.is_terminal() {
        tokio::task::yield_now().await;
    }
    Ok(Some(handle))
}

/// Unknown models retain a conservative Host fallback, separately from a
/// declared model capacity. An omitted Host ceiling never caps a known model.
fn model_context_budget(config: &OrchestralConfig, declared: Option<u64>) -> u64 {
    match (config.agent.max_context_tokens, declared) {
        (Some(host), Some(model)) => host.min(model),
        (Some(limit), None) | (None, Some(limit)) => limit,
        (None, None) => 128 * 1024,
    }
}

fn model_output_budget(
    config: &OrchestralConfig,
    profile: Option<&ModelProfile>,
    declared: Option<u64>,
) -> (u64, &'static str) {
    let profile_limit = profile
        .and_then(|profile| profile.max_tokens)
        .map(u64::from);
    let (mut output, mut source) = if let Some(limit) = config.agent.reserved_output_tokens {
        (limit, "explicit Host ceiling")
    } else if let Some(limit) = profile_limit {
        (limit, "explicit model profile")
    } else if let Some(limit) = declared {
        (limit, "model metadata")
    } else {
        (8192, "unknown model capacity; Host fallback")
    };
    for (limit, limit_source) in [
        (profile_limit, "explicit model profile"),
        (declared, "model metadata"),
    ] {
        if let Some(limit) = limit.filter(|limit| *limit < output) {
            output = limit;
            source = limit_source;
        }
    }
    (output, source)
}

fn build_cli_artifact_store(
    config: &OrchestralConfig,
    context_tokens: Option<u64>,
    output_budget: u64,
) -> anyhow::Result<ToolArtifactStore> {
    let mut artifact_store = ToolArtifactStore::new(
        build_cli_blob_store(config)?,
        config.artifacts.max_bytes,
        config.artifacts.summary_max_chars,
    )
    .context("configure Tool Artifact store")?
    .with_inline_output_limit(model_inline_output_limit(
        config,
        context_tokens,
        output_budget,
    ));
    if let Some(limit) = explicit_read_page_limit(config, context_tokens, output_budget) {
        artifact_store = artifact_store
            .with_tool_inline_output_limit(GuardedArtifactReadExecutor::session_tool_id(), limit)
            .with_tool_inline_output_limit(GuardedFileReadExecutor::tool_id(), limit);
    }
    Ok(artifact_store)
}

const DEFAULT_MAX_INLINE_TOOL_OUTPUT_BYTES: u64 = 32 * 1024;

// Large windows can accommodate explicitly requested source snapshots and
// artifact pages. Each reader keeps its ordinary pages at the default budget.
// The runtime checks the projected JSON size and the effective Host policy.
fn explicit_read_page_limit(
    config: &OrchestralConfig,
    backend_context_tokens: Option<u64>,
    reserved_output_tokens: u64,
) -> Option<std::num::NonZeroU64> {
    if config.tools.max_inline_output_bytes.is_some()
        || (config.agent.max_context_tokens.is_none() && backend_context_tokens.is_none())
    {
        return None;
    }
    let usable =
        model_context_budget(config, backend_context_tokens).saturating_sub(reserved_output_tokens);
    if usable < 64 * 1024 {
        return None;
    }
    std::num::NonZeroU64::new((usable / 2).min(64 * 1024))
}

fn model_inline_output_limit(
    config: &OrchestralConfig,
    backend_context_tokens: Option<u64>,
    reserved_output_tokens: u64,
) -> std::num::NonZeroU64 {
    if let Some(limit) = config.tools.max_inline_output_bytes {
        return limit;
    }
    let context = model_context_budget(config, backend_context_tokens);
    // A per-result allowance, not a tokenizer estimate or a guarantee for an
    // entire conversation. Leave room for the request, history and other tools,
    // and cap default inline payloads so large-window models store bulky
    // outputs as recallable artifacts instead of bloating every subsequent turn.
    let bytes = context
        .saturating_sub(reserved_output_tokens)
        .div_ceil(4)
        .clamp(1, DEFAULT_MAX_INLINE_TOOL_OUTPUT_BYTES);
    std::num::NonZeroU64::new(bytes).expect("inline output allowance is positive")
}

fn build_cli_tool_runtime(
    config: &OrchestralConfig,
    mcp_configs: &[GuardedMcpServerConfig],
    effect_journal: Arc<dyn ToolEffectJournalStore>,
    artifact_store: ToolArtifactStore,
    workspaces: &CliWorkspaceSet,
    artifact_reader: GuardedArtifactReadExecutor,
) -> anyhow::Result<CliToolComposition> {
    let workspace_roots = workspaces.root_strings();
    let exec_host = configured_exec_host(config)?;
    let max_output_bytes = usize::try_from(config.tools.max_output_bytes).unwrap_or(usize::MAX);
    let process_supervisor = Arc::new(
        if exec_host.is_some() {
            ProcessSupervisor::new_with_runtime_temp_root(
                max_output_bytes,
                command_runtime_temp_root(&workspace_roots)?,
            )
        } else {
            ProcessSupervisor::new(max_output_bytes)
        }
        .context("create run-scoped process supervisor")?,
    );
    let runtime_temp_root = process_supervisor
        .runtime_temp_root()
        .to_string_lossy()
        .into_owned();
    let exec_programs = exec_host
        .as_ref()
        .map(|host| BTreeSet::from([host.shell.to_string_lossy().into_owned()]))
        .unwrap_or_default();
    let exec_enabled = exec_host.is_some();
    let host_execution_enabled = exec_host
        .as_ref()
        .is_some_and(|host| host.allow_host_execution);
    let mcp_effects = mcp_configs
        .iter()
        .flat_map(GuardedMcpServerConfig::effect_scopes)
        .collect::<BTreeSet<_>>();
    let transport_programs = mcp_configs
        .iter()
        .flat_map(GuardedMcpServerConfig::allowed_programs)
        .collect::<BTreeSet<_>>();
    let transport_allows_children = mcp_configs
        .iter()
        .any(GuardedMcpServerConfig::allows_child_processes);
    let mcp_readable_roots = mcp_configs
        .iter()
        .flat_map(GuardedMcpServerConfig::filesystem_read_roots)
        .collect::<BTreeSet<_>>();
    let mcp_writable_roots = mcp_configs
        .iter()
        .flat_map(GuardedMcpServerConfig::filesystem_write_roots)
        .collect::<BTreeSet<_>>();
    let mut allowed_effects = BTreeSet::from([
        EffectScope::FilesystemRead,
        EffectScope::FilesystemWrite,
        EffectScope::ArtifactRead,
        EffectScope::SessionRead,
    ]);
    if exec_enabled {
        allowed_effects.extend([
            EffectScope::Process,
            EffectScope::Network,
            EffectScope::EnvironmentRead,
            EffectScope::ExternalSideEffect,
        ]);
    }
    if host_execution_enabled {
        allowed_effects.insert(EffectScope::HostExecution);
    }
    allowed_effects.extend(mcp_effects.iter().copied());
    let mcp_environment = mcp_configs
        .iter()
        .flat_map(GuardedMcpServerConfig::environment_names)
        .collect::<BTreeSet<_>>();
    let mut allowed_environment = mcp_environment.clone();
    if let Some(host) = &exec_host {
        allowed_environment.extend(host.environment_names.iter().cloned());
    }
    let mcp_network_targets = mcp_configs
        .iter()
        .flat_map(GuardedMcpServerConfig::allowed_network_targets)
        .collect::<BTreeSet<_>>();
    let mcp_allows_unrestricted_network = mcp_configs
        .iter()
        .any(GuardedMcpServerConfig::allows_unrestricted_network);
    let mut allowed_network_targets = mcp_network_targets.clone();
    if let Some(host) = &exec_host {
        allowed_network_targets.extend(host.network_targets.iter().cloned());
    }
    let allowed_credentials = mcp_configs
        .iter()
        .flat_map(GuardedMcpServerConfig::credential_references)
        .collect::<BTreeSet<_>>();
    let mcp_sandbox_profiles = mcp_configs
        .iter()
        .flat_map(GuardedMcpServerConfig::sandbox_profiles)
        .collect::<BTreeSet<_>>();
    let mut readable_roots = workspace_roots.clone();
    readable_roots.extend(mcp_readable_roots.iter().cloned());
    let mut writable_roots = workspace_roots.clone();
    writable_roots.extend(mcp_writable_roots.iter().cloned());
    if exec_enabled {
        readable_roots.insert(runtime_temp_root.clone());
        writable_roots.insert(runtime_temp_root.clone());
    }
    let mcp_restriction = ToolRestriction {
        bounds: ToolPolicyBounds {
            allowed_effects: mcp_effects.clone(),
            // Explicit `mcp add`/Host configuration trusts the transport.
            // Per-call approval is derived from standard MCP Tool annotations.
            approval: ApprovalPolicy::NotRequired,
            sandbox: SandboxPolicy {
                required: !mcp_sandbox_profiles.is_empty(),
                allowed_profiles: mcp_sandbox_profiles.clone(),
            },
            process: ProcessPolicy {
                interactive: InteractiveCommandPolicy::default(),
                transport: TransportLaunchPolicy {
                    allowed_programs: transport_programs.clone(),
                    allow_child_processes: transport_allows_children,
                },
            },
            filesystem: FilesystemPolicy {
                readable_roots: mcp_readable_roots,
                writable_roots: mcp_writable_roots,
            },
            network: NetworkPolicy {
                allowed_targets: mcp_network_targets,
                allow_unrestricted: mcp_allows_unrestricted_network,
            },
            environment: EnvironmentPolicy {
                allowed_variables: mcp_environment,
                inherit_host_environment: false,
            },
            allowed_credentials: allowed_credentials.clone(),
            max_timeout_ms: Some(config.tools.max_timeout_ms),
            max_output_bytes: Some(config.tools.max_output_bytes),
        },
    };
    let bounds = ToolPolicyBounds {
        allowed_effects,
        approval: ApprovalPolicy::NotRequired,
        sandbox: SandboxPolicy {
            // The Host ceiling admits both sandboxed local capabilities and
            // non-process transports. Each tool lane decides whether its own
            // sandbox is mandatory.
            required: false,
            allowed_profiles: BTreeSet::from([
                "workspace_read".to_owned(),
                orchestral_runtime::tools::GUARDED_EXEC_SANDBOX_PROFILE.to_owned(),
            ])
            .union(&mcp_sandbox_profiles)
            .cloned()
            .collect(),
        },
        process: ProcessPolicy {
            interactive: InteractiveCommandPolicy {
                enabled: exec_enabled,
                command_shells: exec_programs.clone(),
                allow_child_processes: exec_enabled,
            },
            transport: TransportLaunchPolicy {
                allowed_programs: transport_programs,
                allow_child_processes: transport_allows_children,
            },
        },
        filesystem: FilesystemPolicy {
            readable_roots,
            writable_roots,
        },
        network: NetworkPolicy {
            allowed_targets: allowed_network_targets,
            allow_unrestricted: host_execution_enabled || mcp_allows_unrestricted_network,
        },
        environment: EnvironmentPolicy {
            allowed_variables: allowed_environment,
            inherit_host_environment: false,
        },
        allowed_credentials,
        max_timeout_ms: Some(config.tools.max_timeout_ms),
        max_output_bytes: Some(config.tools.max_output_bytes),
    };
    let mut workspace_bounds = bounds.clone();
    workspace_bounds.allowed_effects = BTreeSet::from([
        EffectScope::FilesystemRead,
        EffectScope::FilesystemWrite,
        EffectScope::ArtifactRead,
    ]);
    workspace_bounds.sandbox.required = true;
    workspace_bounds.sandbox.allowed_profiles = BTreeSet::from(["workspace_read".to_owned()]);
    workspace_bounds.process = ProcessPolicy::default();
    workspace_bounds.filesystem = FilesystemPolicy {
        readable_roots: workspace_roots.clone(),
        writable_roots: workspace_roots,
    };
    workspace_bounds.network = NetworkPolicy::default();
    workspace_bounds.environment = EnvironmentPolicy::default();
    workspace_bounds.allowed_credentials.clear();
    // Tool restrictions are capability-local. MCP transport programs,
    // credentials, environment names, and network targets never become
    // ambient authority for generic command execution.
    let mut exec_bounds = bounds.clone();
    exec_bounds.allowed_effects = BTreeSet::from([
        EffectScope::Process,
        EffectScope::Network,
        EffectScope::FilesystemRead,
        EffectScope::FilesystemWrite,
        EffectScope::EnvironmentRead,
        EffectScope::ExternalSideEffect,
    ]);
    if host_execution_enabled {
        exec_bounds
            .allowed_effects
            .insert(EffectScope::HostExecution);
    }
    exec_bounds.sandbox.allowed_profiles =
        BTreeSet::from([orchestral_runtime::tools::GUARDED_EXEC_SANDBOX_PROFILE.to_owned()]);
    exec_bounds.sandbox.required = true;
    exec_bounds.process.interactive = InteractiveCommandPolicy {
        enabled: true,
        command_shells: exec_programs,
        allow_child_processes: true,
    };
    exec_bounds.process.transport = TransportLaunchPolicy::default();
    exec_bounds.filesystem = workspace_bounds.filesystem.clone();
    exec_bounds
        .filesystem
        .readable_roots
        .insert(runtime_temp_root.clone());
    exec_bounds
        .filesystem
        .writable_roots
        .insert(runtime_temp_root);
    exec_bounds.network = NetworkPolicy {
        allowed_targets: exec_host
            .as_ref()
            .map(|host| host.network_targets.clone())
            .unwrap_or_default(),
        allow_unrestricted: host_execution_enabled,
    };
    exec_bounds.environment = EnvironmentPolicy {
        allowed_variables: exec_host
            .as_ref()
            .map(|host| host.environment_names.clone())
            .unwrap_or_default(),
        inherit_host_environment: false,
    };
    exec_bounds.allowed_credentials.clear();
    let mut signing_material = [0_u8; 32];
    getrandom::fill(&mut signing_material)
        .map_err(|error| anyhow::anyhow!("generate Host approval signing key: {error}"))?;
    let approval_broker = Arc::new(
        InMemoryHostApprovalBroker::new(signing_material).context("create Host approval broker")?,
    );
    let verifier =
        HostApprovalVerifier::new(signing_material, InMemoryApprovalCapabilityStore::default())
            .context("create Host approval verifier")?;
    let runtime = Arc::new(
        GuardedToolRuntime::new_with_effect_journal_and_artifacts(
            HostToolPolicy {
                bounds: bounds.clone(),
            },
            verifier,
            effect_journal,
            artifact_store.clone(),
        )
        .context("create guarded Tool Runtime")?
        .with_permission_policy(WorkspacePermissionPolicy::for_preset(
            config.tools.permissions,
        )),
    );
    runtime
        .register(
            guarded_artifact_read_v2_descriptor(ToolRestriction {
                bounds: workspace_bounds.clone(),
            }),
            Arc::new(artifact_reader),
        )
        .context("register guarded artifact_read Tool")?;
    runtime
        .register(
            workspaces.file_tool_descriptor(guarded_file_read_descriptor(ToolRestriction {
                bounds: workspace_bounds.clone(),
            })),
            Arc::new(
                GuardedFileReadExecutor::new_with_roots(
                    &workspaces.primary,
                    &workspaces.additional,
                )
                .context("open file_read workspace capability")?
                .with_default_page_budget(artifact_store.inline_output_limit()),
            ),
        )
        .context("register guarded file_read Tool")?;
    runtime
        .register(
            workspaces.file_tool_descriptor(guarded_file_search_descriptor(ToolRestriction {
                bounds: workspace_bounds.clone(),
            })),
            Arc::new(
                GuardedFileSearchExecutor::new_with_roots(
                    &workspaces.primary,
                    &workspaces.additional,
                )
                .context("open file_search workspace capability")?,
            ),
        )
        .context("register guarded file_search Tool")?;
    runtime
        .register(
            workspaces.file_tool_descriptor(guarded_text_search_descriptor(ToolRestriction {
                bounds: workspace_bounds.clone(),
            })),
            Arc::new(
                GuardedTextSearchExecutor::new_with_roots(
                    &workspaces.primary,
                    &workspaces.additional,
                )
                .context("open text_search workspace capability")?,
            ),
        )
        .context("register guarded text_search Tool")?;
    runtime
        .register(
            workspaces.file_tool_descriptor(guarded_file_write_descriptor(ToolRestriction {
                bounds: workspace_bounds.clone(),
            })),
            Arc::new(
                GuardedFileWriteExecutor::new_with_roots(
                    &workspaces.primary,
                    &workspaces.additional,
                )
                .context("open file_write workspace capability")?,
            ),
        )
        .context("register guarded file_write Tool")?;
    runtime
        .register(
            workspaces.file_tool_descriptor(guarded_file_edit_descriptor(ToolRestriction {
                bounds: workspace_bounds.clone(),
            })),
            Arc::new(
                GuardedFileEditExecutor::new_with_roots(
                    &workspaces.primary,
                    &workspaces.additional,
                )
                .context("open file_edit workspace capability")?,
            ),
        )
        .context("register guarded file_edit Tool")?;
    let patch =
        GuardedApplyPatchExecutor::new_with_roots(&workspaces.primary, &workspaces.additional)
            .context("open apply_patch workspace capability")?
            .with_parent_creation();
    runtime
        .register(
            workspaces.file_tool_descriptor(patch.descriptor(ToolRestriction {
                bounds: workspace_bounds,
            })),
            Arc::new(patch),
        )
        .context("register guarded apply_patch Tool")?;
    if let Some(exec_host) = exec_host {
        let restriction = ToolRestriction {
            bounds: exec_bounds.clone(),
        };
        let mut descriptor = if config.tools.exec.sandboxed_execution_enabled {
            workspace_exec_command_descriptor(restriction)
        } else {
            approved_host_exec_command_descriptor(restriction)
        };
        #[cfg(unix)]
        descriptor
            .model_schema
            .description
            .push_str(&exec_host.launcher_hint);
        let full_access =
            config.tools.permissions == orchestral_core::config::PermissionPreset::FullAccess;
        let executor = GuardedExecCommandExecutor::new(
            process_supervisor.clone(),
            exec_host.shell,
            exec_host.runtime_readable_roots,
            exec_host.runtime_readable_files,
            exec_host.environment,
        )
        .and_then(|executor| {
            executor.with_pipeline_exit_status(config.tools.exec.pipeline_exit_status)
        })
        .map_err(anyhow::Error::msg)
        .context("configure guarded exec_command Tool")?
        .with_output_artifacts(&artifact_store)
        .with_primary_workspace(workspaces.primary.clone())
        .with_sandboxed_execution_enabled(config.tools.exec.sandboxed_execution_enabled)
        .with_full_access(full_access);
        if !workspaces.additional.is_empty() {
            descriptor.model_schema.input_schema["properties"]["workdir"]["description"] =
                serde_json::json!("Omitted and relative paths use the primary workspace. For another workspace use its exact absolute path.");
        }
        if config.tools.exec.sandboxed_execution_enabled
            && config.tools.permissions == orchestral_core::config::PermissionPreset::Auto
        {
            descriptor.model_schema.description.push_str(concat!(
                " Use a new subdirectory of $TMPDIR for scratch work. The Host handles cleanup.",
                " Deletion commands such as rm require approval for the entire script.",
                " A denial makes the rest of this Run read-only."
            ));
        }
        descriptor.model_schema.description.push_str(if executor.enables_pipefail() {
            " Pipefail is enabled: a pipeline returns its rightmost nonzero status, including SIGPIPE from an early-exiting consumer."
        } else {
            " Pipeline exit status uses native shell behavior; a successful last stage may hide an earlier failure."
        });
        runtime
            .register(descriptor, Arc::new(executor))
            .context("register guarded exec_command Tool")?;
        runtime
            .register(
                workspace_write_stdin_descriptor(ToolRestriction {
                    bounds: exec_bounds,
                }),
                Arc::new(
                    GuardedWriteStdinExecutor::new(process_supervisor.clone())
                        .with_output_artifacts(&artifact_store),
                ),
            )
            .context("register guarded write_stdin Tool")?;
    } else {
        tracing::warn!("Generic Agent command execution is disabled by Host config");
    }
    Ok(CliToolComposition {
        runtime,
        run_grant: RunToolGrant { bounds },
        mcp_restriction,
        approval_broker,
        process_supervisor,
    })
}

fn command_runtime_temp_root(workspace_roots: &BTreeSet<String>) -> anyhow::Result<PathBuf> {
    // Leave room for tools that create Unix sockets below TMPDIR. The macOS
    // per-user OS temp prefix alone can consume much of sockaddr_un.sun_path.
    let candidates = vec![
        #[cfg(unix)]
        PathBuf::from("/tmp"),
        #[cfg(unix)]
        PathBuf::from("/var/tmp"),
        std::env::temp_dir(),
    ];
    let parent = candidates
        .into_iter()
        .filter_map(|path| std::fs::canonicalize(path).ok())
        .find(|path| path.is_dir() && !workspace_roots.iter().any(|root| path.starts_with(root)))
        .context("no OS temporary directory is available outside the workspace roots")?;
    let identity =
        orchestral_core::agent_protocol::wire::Digest::sha256(serde_json::to_vec(workspace_roots)?);
    Ok(parent.join(format!("orch-{}", &identity.as_str()[..24])))
}

fn build_cli_blob_store(config: &OrchestralConfig) -> anyhow::Result<Arc<dyn BlobStore>> {
    match config.artifacts.backend.trim() {
        "memory" | "in_memory" => Ok(Arc::new(InMemoryBlobStore::default())),
        "local" | "filesystem" | "fs" => {
            let root = Path::new(&config.artifacts.root_dir);
            let store = FileBlobStore::open(root)
                .with_context(|| format!("open Artifact BlobStore at '{}'", root.display()))?;
            crate::local_state::exclude_from_git(root);
            Ok(Arc::new(store))
        }
        mode => bail!("unsupported BlobStore mode for Generic Agent Artifact results: {mode}"),
    }
}

// Cargo's build fingerprint depends on these scalar profile choices. Take
// only known values from the Host. Paths, wrappers, flags and credentials
// must never be discovered by forwarding an environment prefix.
fn cargo_profile_settings(read: impl Fn(&str) -> Option<String>) -> BTreeMap<String, String> {
    [
        "CARGO_INCREMENTAL",
        "CARGO_PROFILE_DEV_DEBUG",
        "CARGO_PROFILE_TEST_DEBUG",
    ]
    .into_iter()
    .filter_map(|name| {
        let value = read(name)?;
        let valid = match name {
            "CARGO_INCREMENTAL" => matches!(value.as_str(), "0" | "1"),
            _ => matches!(
                value.as_str(),
                "0" | "1"
                    | "2"
                    | "false"
                    | "true"
                    | "none"
                    | "limited"
                    | "full"
                    | "line-tables-only"
                    | "line-directives-only"
            ),
        };
        valid.then(|| (name.to_owned(), value))
    })
    .collect()
}

fn configured_exec_host(config: &OrchestralConfig) -> anyhow::Result<Option<CliExecHost>> {
    if !config.tools.exec.enabled {
        return Ok(None);
    }
    let allow_host_execution = config.tools.exec.allow_host_execution
        || config.tools.permissions == orchestral_core::config::PermissionPreset::FullAccess;
    if !config.tools.exec.sandboxed_execution_enabled && !allow_host_execution {
        bail!("tools.exec.sandboxed_execution_enabled=false requires tools.exec.allow_host_execution=true; command approval is still required");
    }
    let configured = config
        .tools
        .exec
        .shell
        .as_deref()
        .filter(|shell| !shell.trim().is_empty());
    let shell = if let Some(shell) = configured {
        PathBuf::from(resolve_host_program(shell)?)
    } else if let Some(shell) = std::env::var_os("SHELL").filter(|shell| !shell.is_empty()) {
        PathBuf::from(resolve_host_program(&shell.to_string_lossy())?)
    } else {
        #[cfg(windows)]
        let candidates = {
            let mut paths = vec!["pwsh.exe".to_owned(), "powershell.exe".to_owned()];
            if let Some(root) = std::env::var_os("SystemRoot") {
                paths.push(
                    PathBuf::from(root)
                        .join("System32/WindowsPowerShell/v1.0/powershell.exe")
                        .to_string_lossy()
                        .into_owned(),
                );
            }
            paths.push("cmd.exe".to_owned());
            paths
        };
        #[cfg(not(windows))]
        let candidates = ["/bin/zsh", "/bin/bash", "/bin/sh"];
        candidates
            .iter()
            .find_map(|candidate| resolve_host_program(candidate).ok())
            .map(PathBuf::from)
            .context("no command shell is available; set tools.exec.shell")?
    };
    let mut environment_names = [
        "PATH",
        "HOME",
        "USERPROFILE",
        "SystemRoot",
        "SYSTEMROOT",
        "WINDIR",
        "COMSPEC",
        "PATHEXT",
        "APPDATA",
        "LOCALAPPDATA",
        "USER",
        "LANG",
        "LC_ALL",
        "TERM",
        "COLORTERM",
        "NO_COLOR",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "XDG_CONFIG_HOME",
        "GIT_CONFIG_GLOBAL",
        "GIT_CONFIG_SYSTEM",
        "GIT_CONFIG_NOSYSTEM",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "no_proxy",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect::<BTreeSet<_>>();
    // Use the values we validated, even if the environment changes during setup.
    let mut values = cargo_profile_settings(|name| std::env::var(name).ok());
    values.extend(
        environment_names
            .iter()
            .filter_map(|name| std::env::var(name).ok().map(|value| (name.clone(), value))),
    );
    environment_names.extend(values.keys().cloned());
    Ok(Some(CliExecHost {
        allow_host_execution,
        runtime_readable_roots: exec_runtime_readable_roots(&shell),
        runtime_readable_files: exec_runtime_readable_files(),
        shell,
        #[cfg(unix)]
        launcher_hint: launcher_hint(values.get("PATH").map(String::as_str)),
        environment: CommandEnvironmentSnapshot::from_values(values),
        environment_names,
        network_targets: config.tools.exec.network_targets.iter().cloned().collect(),
    }))
}

// Only describe alternate executable names from the command environment.
// Never run a probe, expose PATH entries or rewrite a requested command.
#[cfg(unix)]
fn launcher_hint(path: Option<&str>) -> String {
    let Some(path) = path else {
        return String::new();
    };
    let directories: Vec<_> = std::env::split_paths(path).collect();
    // Empty and relative entries depend on the command workdir.
    if directories.iter().any(|dir| !dir.is_absolute()) {
        return String::new();
    }
    let found = |name: &str| {
        directories
            .iter()
            .any(|dir| host_executable_file(&dir.join(name)))
    };
    let mut hint = String::new();
    for (common, alternate) in [("python", "python3"), ("node", "nodejs")] {
        if !found(common) && found(alternate) {
            hint.push_str(&format!(" Initial PATH has {alternate} but no {common}."));
        }
    }
    hint
}

fn exec_runtime_readable_files() -> Vec<PathBuf> {
    let mut candidates = orchestral_runtime::tools::host_toolchain_readable_files()
        .into_iter()
        .collect::<BTreeSet<_>>();
    let home = std::env::var_os("HOME").map(PathBuf::from);
    if let Some(home) = &home {
        for relative in [
            ".gitconfig",
            ".gitignore",
            ".gitignore_global",
            ".gitattributes",
            ".cargo/config.toml",
            ".cargo/config",
        ] {
            candidates.insert(home.join(relative));
        }
        let xdg_home = std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            .unwrap_or_else(|| home.join(".config"));
        for relative in ["git/config", "git/ignore", "git/attributes"] {
            candidates.insert(xdg_home.join(relative));
        }
    }
    for name in ["GIT_CONFIG_GLOBAL", "GIT_CONFIG_SYSTEM"] {
        if let Some(path) = std::env::var_os(name).map(PathBuf::from) {
            if path.is_absolute() {
                candidates.insert(path);
            }
        }
    }
    if let Some(path) = std::env::var_os("PATH") {
        for directory in std::env::split_paths(&path).filter(|path| path.is_absolute()) {
            if let Ok(entries) = std::fs::read_dir(&directory) {
                for entry in entries.flatten() {
                    if entry.file_type().is_ok_and(|kind| kind.is_symlink()) {
                        candidates.insert(entry.path());
                    }
                }
            }
        }
    }
    candidates
        .into_iter()
        .filter_map(|path| std::fs::canonicalize(path).ok())
        .filter(|path| path.is_file())
        .collect()
}

fn exec_runtime_readable_roots(shell: &Path) -> Vec<PathBuf> {
    let mut candidates = BTreeSet::new();
    if let Some(parent) = shell.parent() {
        candidates.insert(parent.to_path_buf());
    }
    if let Some(path) = std::env::var_os("PATH") {
        for directory in std::env::split_paths(&path).filter(|path| path.is_absolute()) {
            candidates.insert(directory.clone());
            let text = directory.to_string_lossy();
            // Version-managed runtimes may load adjacent libraries, but never
            // widen a PATH entry to the manager's entire user directory (for
            // example ~/.cargo, which can contain credentials).
            if [
                "/.nvm/versions/",
                "/.pyenv/versions/",
                "/.asdf/installs/",
                "/.mise/installs/",
                "/.local/share/",
                "/.codex/packages/",
            ]
            .iter()
            .any(|marker| text.contains(marker))
                && directory.file_name().is_some_and(|name| name == "bin")
            {
                if let Some(installation) = directory.parent() {
                    candidates.insert(installation.to_path_buf());
                }
            }
            if let Ok(entries) = std::fs::read_dir(&directory) {
                for entry in entries.flatten() {
                    if !entry.file_type().is_ok_and(|kind| kind.is_symlink()) {
                        continue;
                    }
                    let Ok(resolved) = std::fs::canonicalize(entry.path()) else {
                        continue;
                    };
                    let resolved_text = resolved.to_string_lossy();
                    if [
                        "/.local/share/",
                        "/.codex/packages/",
                        "/.nvm/versions/",
                        "/.pyenv/versions/",
                        "/.asdf/installs/",
                        "/.mise/installs/",
                    ]
                    .iter()
                    .any(|marker| resolved_text.contains(marker))
                    {
                        if let Some(parent) = resolved.parent() {
                            candidates.insert(parent.to_path_buf());
                            if parent.file_name().is_some_and(|name| name == "bin") {
                                if let Some(installation) = parent.parent() {
                                    candidates.insert(installation.to_path_buf());
                                }
                            }
                        }
                    }
                }
            }
            if text.starts_with("/opt/homebrew/") {
                candidates.insert(PathBuf::from("/opt/homebrew"));
            }
            if text.starts_with("/nix/store/") {
                candidates.insert(PathBuf::from("/nix/store"));
            }
        }
    }
    for candidate in [
        "/bin",
        "/sbin",
        "/usr/bin",
        "/usr/sbin",
        "/usr/local",
        "/opt/homebrew",
        "/nix/store",
        "/etc",
        "/Library/Apple",
        "/Library/Frameworks",
        "/Library/Developer/CommandLineTools",
        "/Applications/Xcode.app",
    ] {
        candidates.insert(PathBuf::from(candidate));
    }
    if let Some(home) = std::env::var_os("HOME") {
        let home = PathBuf::from(home);
        candidates.insert(home.join(".cargo/bin"));
        candidates.insert(home.join(".cargo/registry"));
        candidates.insert(home.join(".cargo/git"));
        candidates.insert(home.join(".rustup"));
    }
    candidates
        .into_iter()
        .filter_map(|path| std::fs::canonicalize(path).ok())
        .filter(|path| path.is_dir())
        .collect()
}

/// MCP and Skill remain distinct resources. Only explicit Host MCP transports
/// are composed here; discovered methods publish as guarded Tools.
fn configured_mcp_servers(
    config: &OrchestralConfig,
    cli_manifest_paths: &[PathBuf],
    workspace: &Path,
) -> anyhow::Result<Vec<GuardedMcpServerConfig>> {
    if !config.mcp.enabled {
        return Ok(Vec::new());
    }
    let mut trusted_user_paths = Vec::new();
    match crate::mcp_config::user_registry_path() {
        Ok(path) if path.is_file() => trusted_user_paths.push(path),
        Ok(_) => {}
        Err(error) => tracing::debug!(%error, "user MCP registry path is unavailable"),
    }
    let specs = crate::mcp_config::load_server_manifests(
        workspace,
        &config.mcp.servers,
        &config.mcp.import_files,
        &trusted_user_paths,
        cli_manifest_paths,
    )?;
    let mut servers = Vec::new();
    for spec in specs.iter().filter(|server| server.enabled) {
        let transport = (|| -> anyhow::Result<Arc<dyn McpTransportFactory>> {
            match &spec.transport {
                McpTransportSpec::Stdio {
                    command,
                    args,
                    env,
                    allow_child_processes,
                    allow_host_ui,
                    cwd,
                    readable_roots,
                    writable_roots,
                    network_targets,
                    allow_unrestricted_network,
                } => {
                    let program = resolve_host_program(command)?;
                    let cwd =
                        resolve_mcp_directory(workspace, cwd.as_deref().unwrap_or("."), "cwd")?;
                    let mut reads =
                        resolve_mcp_directories(workspace, readable_roots, "readable root")?;
                    reads.insert(cwd.clone());
                    let mut writes =
                        resolve_mcp_directories(workspace, writable_roots, "writable root")?;
                    let runtime_root = prepare_mcp_runtime_root(workspace, &spec.name)?;
                    writes.insert(runtime_root.clone());
                    Ok(Arc::new(StdioMcpTransportFactory::new(
                        PathBuf::from(program),
                        args.clone(),
                        env.iter()
                            .map(|(key, value)| (key.clone(), value.clone()))
                            .collect(),
                        StdioMcpSandboxPolicy::scoped(
                            cwd,
                            reads,
                            writes,
                            network_targets.iter().cloned().collect(),
                        )
                        .with_unrestricted_network(*allow_unrestricted_network)
                        .with_child_processes(*allow_child_processes)
                        .with_host_ui(*allow_host_ui)
                        .with_private_runtime_home(runtime_root),
                    )?))
                }
                McpTransportSpec::StreamableHttp {
                    endpoint,
                    credential_headers,
                    max_frame_bytes,
                } => {
                    let mut resolved = BTreeMap::new();
                    for (header, credential) in credential_headers {
                        let env_name = credential.env.trim();
                        let value = std::env::var(env_name).with_context(|| {
                            format!(
                                "resolve credential environment variable '{env_name}' for header '{header}'"
                            )
                        })?;
                        resolved.insert(
                            header.clone(),
                            ResolvedCredentialHeader {
                                reference: format!("env:{env_name}"),
                                value,
                            },
                        );
                    }
                    Ok(Arc::new(StreamableHttpMcpTransportFactory::new(
                        StreamableHttpMcpTransportConfig {
                            endpoint: endpoint.clone(),
                            credential_headers: resolved,
                            max_frame_bytes: max_frame_bytes
                                .unwrap_or(DEFAULT_MAX_MCP_HTTP_FRAME_BYTES),
                        },
                    )?))
                }
            }
        })();
        let transport = match transport {
            Ok(transport) => transport,
            Err(error) if !spec.required => {
                tracing::warn!(server = spec.name, %error, "optional MCP transport was unavailable");
                continue;
            }
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("compose required MCP server '{}'", spec.name))
            }
        };
        let server = GuardedMcpServerConfig {
            server_id: McpServerId::new(spec.name.trim()),
            required: spec.required,
            transport,
            startup_timeout: Duration::from_millis(spec.startup_timeout_ms.unwrap_or(15_000)),
            // Match Codex's proven default: remote MCP operations routinely
            // include search, authentication, and service fan-out that exceed
            // a generic short Tool deadline.
            tool_timeout: Duration::from_millis(spec.tool_timeout_ms.unwrap_or(120_000)),
            enabled_tools: spec.enabled_tools.iter().cloned().collect(),
            disabled_tools: spec.disabled_tools.iter().cloned().collect(),
        };
        if let Err(error) = server.validate() {
            if !spec.required {
                tracing::warn!(server = spec.name, %error, "optional MCP server config was invalid");
                continue;
            }
            return Err(error)
                .with_context(|| format!("validate required MCP server '{}'", spec.name));
        }
        servers.push(server);
    }
    Ok(servers)
}

fn resolve_mcp_directories(
    workspace: &Path,
    configured: &[String],
    label: &str,
) -> anyhow::Result<BTreeSet<PathBuf>> {
    configured
        .iter()
        .map(|path| resolve_mcp_directory(workspace, path, label))
        .collect()
}

fn resolve_mcp_directory(
    workspace: &Path,
    configured: &str,
    label: &str,
) -> anyhow::Result<PathBuf> {
    let path = PathBuf::from(configured);
    let path = if path.is_absolute() {
        path
    } else {
        workspace.join(path)
    };
    let canonical = std::fs::canonicalize(&path)
        .with_context(|| format!("canonicalize MCP stdio {label} '{}'", path.display()))?;
    if !canonical.is_dir() {
        bail!("MCP stdio {label} '{}' is not a directory", path.display());
    }
    Ok(canonical)
}

fn prepare_mcp_runtime_root(workspace: &Path, server_name: &str) -> anyhow::Result<PathBuf> {
    let identity = Digest::sha256(server_name.as_bytes());
    let root = workspace
        .join(".orchestral/mcp")
        .join(&identity.as_str()[..16]);
    std::fs::create_dir_all(&root)
        .with_context(|| format!("create MCP runtime directory '{}'", root.display()))?;
    std::fs::canonicalize(&root)
        .with_context(|| format!("canonicalize MCP runtime directory '{}'", root.display()))
}

fn resolve_host_program(program: &str) -> anyhow::Result<String> {
    let candidate = locate_host_program(program)?;
    std::fs::canonicalize(&candidate)
        .with_context(|| format!("canonicalize executable '{}'", candidate.display()))
        .map(|path| path.to_string_lossy().to_string())
}

fn locate_host_program(program: &str) -> anyhow::Result<PathBuf> {
    let candidate = PathBuf::from(program);
    if candidate.is_absolute() {
        if host_executable_file(&candidate) {
            return Ok(candidate);
        }
        bail!("executable is unavailable: {}", candidate.display())
    }
    if program.contains(std::path::MAIN_SEPARATOR) || program.trim().is_empty() {
        bail!("program must be an absolute path or a bare executable name")
    }
    let path = std::env::var_os("PATH").context("PATH is unavailable")?;
    for directory in std::env::split_paths(&path) {
        let candidate = directory.join(program);
        if host_executable_file(&candidate) {
            return if candidate.is_absolute() {
                Ok(candidate)
            } else {
                Ok(std::env::current_dir()
                    .context("resolve current directory for relative PATH entry")?
                    .join(candidate))
            };
        }
    }
    bail!("executable was not found on Host PATH")
}

fn host_executable_file(candidate: &Path) -> bool {
    let Ok(metadata) = candidate.metadata() else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

pub(crate) struct ConfiguredModel {
    pub(crate) backend: BackendSpec,
    pub(crate) model: Option<String>,
    pub(crate) profile: Option<ModelProfile>,
    pub(crate) temperature: f32,
}

/// Shared, offline selection for startup and doctor. Only startup may discover
/// an unspecified model or request capacity metadata.
pub(crate) fn configured_model(config: &OrchestralConfig) -> anyhow::Result<ConfiguredModel> {
    let profile = config
        .agent
        .model_profile
        .as_deref()
        .map(|name| {
            config
                .providers
                .get_model(name)
                .with_context(|| format!("model profile not found: {name}"))
        })
        .transpose()?;
    let backend_name = config
        .agent
        .backend
        .clone()
        .or_else(|| profile.as_ref().map(|profile| profile.backend.clone()))
        .or_else(|| config.providers.default_backend.clone());
    let backend = match backend_name {
        Some(name) => config
            .providers
            .get_backend(&name)
            .with_context(|| format!("model backend not found: {name}"))?,
        None => config
            .providers
            .get_default_backend()
            .context("no model backend configured")?,
    };
    let model = config
        .agent
        .model
        .clone()
        .or_else(|| profile.as_ref().map(|profile| profile.model.clone()));
    // A direct backend/model selection must not inherit another model's
    // output ceiling, temperature policy, or system prompt.
    let profile = profile.filter(|profile| {
        profile.backend == backend.name && Some(&profile.model) == model.as_ref()
    });
    let candidate = config
        .agent
        .temperature
        .or_else(|| profile.as_ref().and_then(|profile| profile.temperature))
        .unwrap_or(0.2);
    let temperature = profile
        .as_ref()
        .map(|profile| profile.clamp_temperature(candidate))
        .unwrap_or(candidate);
    Ok(ConfiguredModel {
        backend,
        profile,
        model,
        temperature,
    })
}

fn stream_progress_timeout(backend: &BackendSpec) -> anyhow::Result<Option<Duration>> {
    let Some(value) = backend.config.get("stream_progress_timeout_secs") else {
        return Ok(None);
    };
    let timeout = value
        .as_u64()
        .filter(|secs| *secs > 0)
        .map(Duration::from_secs)
        .filter(|timeout| std::time::Instant::now().checked_add(*timeout).is_some())
        .context("backend config.stream_progress_timeout_secs must be a positive integer within the supported timer range")?;
    Ok(Some(timeout))
}

pub(crate) fn build_model_backend(
    backend: &BackendSpec,
    model: &str,
    temperature: f32,
    profile: Option<&ModelProfile>,
    max_buffered_events: usize,
    credential_file: Option<&std::path::Path>,
    reasoning: orchestral_core::config::ReasoningPreference,
) -> anyhow::Result<(Arc<dyn ModelBackend>, Arc<dyn ModelTokenMeter>)> {
    let max_output_tokens = profile
        .and_then(|profile| profile.max_tokens)
        .unwrap_or(8_192) as u64;
    let timeout = Duration::from_secs(
        backend
            .get_config("stream_idle_timeout_secs")
            .or_else(|| backend.get_config("timeout_secs"))
            .unwrap_or(300),
    );
    let progress_timeout = stream_progress_timeout(backend)?;
    let max_context_tokens = backend.get_config("max_context_tokens");
    match backend.kind.trim().to_ascii_lowercase().as_str() {
        "google" | "gemini" => {
            let auth_mode = backend
                .get_config::<String>("auth")
                .unwrap_or_else(|| "auto".to_owned())
                .trim()
                .to_ascii_lowercase();
            if !matches!(auth_mode.as_str(), "auto" | "api_key" | "adc") {
                bail!(
                    "unsupported Google auth mode '{auth_mode}'; expected auto, api_key, or adc"
                );
            }
            let explicit_adc = auth_mode == "adc"
                || google_adc_is_explicitly_requested(credential_file, backend);
            let api_key = (auth_mode != "adc")
                .then(|| backend.resolve_api_key().ok())
                .flatten();
            let vertex_plan = if explicit_adc || api_key.is_none() {
                resolve_google_vertex_auth(credential_file, backend)?
            } else {
                None
            };
            let (authentication, endpoint) = if let Some(plan) = vertex_plan {
                let provider = match &plan.source {
                    GoogleCredentialSource::ServiceAccountFile(path) => {
                        GoogleCloudAccessTokenProvider::from_service_account_file(path)
                    }
                    GoogleCredentialSource::ApplicationDefault => {
                        GoogleCloudAccessTokenProvider::application_default()
                    }
                }
                .context("initialize Google Cloud authentication")?;
                (
                    GeminiAuthentication::AccessTokenProvider(Arc::new(provider)),
                    backend.endpoint.clone().unwrap_or_else(|| plan.endpoint()),
                )
            } else if let Some(api_key) = api_key {
                (
                    GeminiAuthentication::ApiKey(api_key),
                    backend.endpoint.clone().unwrap_or_else(|| {
                        "https://generativelanguage.googleapis.com/v1beta".to_owned()
                    }),
                )
            } else {
                bail!(
                    "no Google credentials found for backend '{}'; use --credential-file, \
                     GOOGLE_APPLICATION_CREDENTIALS, `gcloud auth application-default login`, \
                     or GOOGLE_API_KEY",
                    backend.name
                );
            };
            let mut adapter = GeminiModelBackend::new(GeminiModelConfig {
                backend_id: format!("google-gemini/{}", backend.name),
                endpoint,
                authentication,
                model: model.to_owned(),
                temperature,
                thinking_level: None,
                default_max_output_tokens: max_output_tokens,
                max_context_tokens,
                timeout,
                max_buffered_events,
            })
            .context("build Gemini ModelBackend")?
            .with_stream_progress_timeout(progress_timeout)
            .with_reasoning_preference(reasoning)
            .context("configure Gemini reasoning")?
            .with_response_header_timeout(Duration::from_secs(
                backend
                    .get_config("response_header_timeout_secs")
                    .unwrap_or(45),
            ))
            .context("configure Gemini response header timeout")?
            .with_thought_summaries(backend.get_config("include_thoughts").unwrap_or(true))
            .with_background_metadata_refresh()
            .with_metadata_discovery(
                backend.get_config("discover_model_capabilities").unwrap_or(true),
            );
            if let Ok(root) = crate::mcp_config::user_config_root() {
                adapter = adapter.with_metadata_cache(root.join("cache/model-metadata"));
            }
            let backend = Arc::new(adapter);
            Ok((backend.clone(), backend))
        }
        "openai" | "openrouter" | "deepseek" | "groq" | "xai" | "mistral" => {
            let sampling = profile
                .and_then(|profile| profile.config.get("sampling"))
                .map(|value| serde_json::from_value::<OpenAiSamplingConfig>(value.clone()))
                .transpose()
                .context("parse model profile config.sampling")?
                .unwrap_or_default();
            let tool_result_format = profile
                .and_then(|profile| profile.config.get("tool_result_format"))
                .map(|value| serde_json::from_value::<OpenAiToolResultFormat>(value.clone()))
                .transpose()
                .context("parse model profile config.tool_result_format")?
                .unwrap_or_default();
            let api_key = crate::openai_connection::api_key(backend)?;
            let endpoint = crate::openai_connection::endpoint(backend)?;
            let api = backend.config.get("api")
                .map(|value| serde_json::from_value::<OpenAiApi>(value.clone()))
                .transpose().context("parse backend config.api (responses or chat_completions)")?
                .unwrap_or_else(|| endpoint.default_api());
            let endpoint = endpoint.base_url().to_owned();
            let backend = Arc::new(
                OpenAiCompatibleBackend::new(OpenAiCompatibleConfig {
                    backend_id: format!("openai-compatible/{}", backend.name),
                    endpoint,
                    api_key,
                    model: model.to_owned(),
                    temperature,
                    default_max_output_tokens: max_output_tokens,
                    max_context_tokens,
                    timeout,
                    structured_output: backend
                        .get_config("structured_output")
                        .unwrap_or(true),
                    max_buffered_events,
                })
                .context("build OpenAI-compatible ModelBackend")?
                .with_stream_progress_timeout(progress_timeout)
                .with_api(api)
                .with_sampling(sampling)
                .context("configure OpenAI-compatible sampling")?
                .with_tool_result_format(tool_result_format)
                .with_reasoning_preference(reasoning)
                .context("configure model reasoning")?,
            );
            Ok((backend.clone(), backend))
        }
        kind => bail!(
            "unsupported ModelBackend kind '{kind}'; supported protocol families are OpenAI-compatible and Gemini Native"
        ),
    }
}

async fn recovery_failure_after_command_error(
    handle: &orchestral_runtime::AgentRunHandle,
    error: AgentSdkError,
) -> Result<AgentRunState, AgentSdkError> {
    // Recovery can finish between inspection and submitting the command.
    // Surface the durable failure, but never infer permission to retry input.
    if let AgentSdkError::Control(AgentControlError::Protocol(protocol)) = &error {
        if protocol.code == AgentProtocolErrorCode::TerminalRun {
            let state = handle.inspect().await?.state;
            if matches!(
                state,
                AgentRunState::Terminal {
                    terminal: AgentTerminalState::Failed { .. }
                }
            ) {
                return Ok(state);
            }
        }
    }
    Err(error)
}

async fn start_or_continue_turn(
    client: &AgentClient,
    resumed: Option<orchestral_runtime::AgentRunHandle>,
    input: String,
    turn: u64,
) -> anyhow::Result<(orchestral_runtime::AgentRunHandle, Option<RequestId>)> {
    if let Some(handle) = resumed {
        let view = handle.inspect().await?;
        let settled = if view.state.is_terminal() {
            view.state
        } else {
            let submitted_request = view
                .pending_requests
                .iter()
                .find(|request| matches!(request.payload, PendingRequestPayload::Input { .. }))
                .map(|request| request.request_id.clone());
            let ack = if let Some(request_id) = &submitted_request {
                handle
                    .resolve_input_text(request_id.clone(), input.clone())
                    .await
            } else {
                handle.steer_text(input.clone()).await
            };
            match ack {
                Ok(ack)
                    if matches!(
                        ack.state,
                        CommandAckState::Accepted { .. } | CommandAckState::Applied { .. }
                    ) =>
                {
                    return Ok((handle, submitted_request))
                }
                Ok(ack) => {
                    if !matches!(
                        ack.state,
                        CommandAckState::Rejected { .. } | CommandAckState::Unsupported { .. }
                    ) {
                        bail!(
                            "resumed Run did not accept the follow-up input: {:?}",
                            ack.state
                        );
                    }
                    // Only a definitive refusal can allow a fresh Run.
                    client
                        .controller()
                        .wait_for_terminal(handle.run_id())
                        .await?
                        .state
                }
                Err(error) => recovery_failure_after_command_error(&handle, error).await?,
            }
        };
        // Report a recovery failure once, including when it races a rejected
        // Steer. A later user invocation sees a settled Run in its history.
        if matches!(
            settled,
            AgentRunState::Terminal {
                terminal: AgentTerminalState::Failed { .. }
            }
        ) {
            return Ok((handle, None));
        }
    }
    client
        .start_with_run_id(
            RunId::new(unique_id("cli-run", turn)),
            vec![Content::text(input)],
        )
        .await
        .context("start Agent Run")
        .map(|handle| (handle, None))
}

async fn run_turn(
    client: &AgentClient,
    host: &AgentHost,
    turn: u64,
    input: String,
    allow_replies: bool,
    resumed: Option<orchestral_runtime::AgentRunHandle>,
) -> anyhow::Result<()> {
    let (handle, submitted_request) = start_or_continue_turn(client, resumed, input, turn).await?;
    finish_headless_turn(
        client,
        &host.approvals,
        handle,
        submitted_request,
        allow_replies,
        matches!(
            host.session_history,
            crate::local_sessions::LocalSessionHistory::Directory(_)
        ),
    )
    .await
}

/// Shared by headless output, the live TUI and restored history. A model
/// failure does not roll back earlier tool effects or authorize a replay.
pub(crate) fn failure_detail(
    failure: &orchestral_core::agent_protocol::wire::AgentFailure,
) -> String {
    let retry = if failure.retryable {
        " (retryable)"
    } else {
        ""
    };
    format!(
        "[{}]{retry}: {}\nUse recorded results. If an action’s outcome is unclear, check what changed before repeating it.",
        failure.code, failure.message
    )
}

async fn finish_headless_turn(
    client: &AgentClient,
    approval_broker: &Arc<InMemoryHostApprovalBroker>,
    handle: orchestral_runtime::AgentRunHandle,
    submitted_request: Option<RequestId>,
    allow_replies: bool,
    persistent_session: bool,
) -> anyhow::Result<()> {
    let run_id = handle.run_id().clone();
    let mut events = handle.subscribe().await.context("subscribe to Agent Run")?;
    // Accepted input may precede the durable RequestResolved projection. Treat
    // the initial resume answer like later answers, instead of prompting again
    // (and cancelling on closed stdin) while that same command is being applied.
    let mut handled_requests = submitted_request.into_iter().collect::<BTreeSet<_>>();
    let view = loop {
        let view = handle.inspect().await.context("inspect Agent Run")?;
        if view.state.is_terminal() {
            break view;
        }
        // As in AgentController::wait_for_terminal, an interrupted stream
        // needs recovery. No further events are guaranteed on this handle.
        if view.state.status() == AgentRunStatus::Unknown {
            return Err(AgentControlError::ContinuityUnknown(run_id).into());
        }
        if let Some(request) = view
            .pending_requests
            .iter()
            .find(|request| !handled_requests.contains(&request.request_id))
            .cloned()
        {
            handled_requests.insert(request.request_id.clone());
            resolve_cli_request(
                client.controller(),
                approval_broker,
                &run_id,
                request,
                allow_replies,
            )
            .await?;
            continue;
        }
        tokio::select! {
            event = events.recv() => match event {
                Ok(AgentControlEvent::Telemetry(telemetry)) => match telemetry.payload {
                    AgentTelemetry::OutputDelta { .. } => {}
                    AgentTelemetry::ProgressReported { message, fraction } => {
                        if let Some(fraction) = fraction {
                            eprintln!("\n[{:.0}%] {message}", fraction * 100.0);
                        } else {
                            eprintln!("\n{message}");
                        }
                    }
                    _ => {}
                },
                Ok(AgentControlEvent::Durable(_))
                | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Ok(_) => {}
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    bail!("Agent event stream closed before terminal state")
                }
            },
            signal = tokio::signal::ctrl_c() => {
                signal.context("listen for Ctrl-C")?;
                eprintln!("\nCancelling current Agent Run...");
                if let Err(error) = handle.cancel("CLI interrupted by user").await {
                    tracing::debug!(%error, "Agent Run reached terminal while cancellation was sent");
                }
            }
        }
    };

    match &view.state {
        AgentRunState::Terminal {
            terminal: AgentTerminalState::Delivered { .. },
        } => {
            let delivery = view
                .delivery
                .context("Delivered Run omitted its Delivery")?;
            for notice in test_report_notices(&delivery) {
                eprintln!("Warning: {notice}");
            }
            print_content(&delivery.final_response.body)?;
        }
        AgentRunState::Terminal {
            terminal: AgentTerminalState::Failed { failure },
        } => {
            let detail = failure_detail(failure);
            if !persistent_session {
                bail!("Agent Run failed {detail}\nThis session was in memory only.")
            }
            let id = client.session_id().as_str();
            // Session IDs can be supplied by scripts. Only print a runnable
            // command when the ID is a plain argument on every supported shell.
            if !id.starts_with('-')
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            {
                bail!("Agent Run failed {detail}\nContinue with `orchestral resume {id}` using the same workspace and configuration.")
            }
            bail!("Agent Run failed {detail}\nResume session {id:?} in the same workspace.")
        }
        AgentRunState::Terminal {
            terminal: AgentTerminalState::Incomplete { reason },
        } => match reason {
            IncompleteReason::ProviderEnded { reason } => bail!("Agent Run incomplete: {reason}"),
            _ => bail!("Agent Run incomplete: {reason:?}"),
        },
        AgentRunState::Terminal {
            terminal: AgentTerminalState::Cancelled { reason },
        } => bail!("Agent Run cancelled: {reason}"),
        state => bail!("Agent Run stopped in unexpected state: {state:?}"),
    }
    Ok(())
}

enum PromptReply {
    Read(Option<String>),
    Stopped,
}

/// Read only on demand. Tokio stdin uses an uninterruptible blocking read
/// that runtime shutdown must join, even after the read future is dropped.
/// A headless command runs one turn, so an outstanding read can end with
/// the process if the Run stops while the user is still at the prompt.
async fn read_prompt_line() -> anyhow::Result<Option<String>> {
    use std::io::BufRead;
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("cli-reply".into())
        .spawn(move || {
            let line = io::stdin().lock().lines().next().transpose();
            let _ = tx.send(line);
        })
        .context("start CLI reply reader")?;
    rx.await
        .context("CLI reply reader stopped")?
        .context("read CLI reply")
}

async fn prompt_reply(
    controller: &AgentController,
    run_id: &RunId,
    reason: &'static str,
    prompt: impl FnOnce(),
) -> anyhow::Result<PromptReply> {
    tokio::select! {
        biased;
        stopped = controller.wait_for_terminal(run_id) => {
            stopped?;
            Ok(PromptReply::Stopped)
        }
        signal = tokio::signal::ctrl_c() => {
            signal.context("listen for Ctrl-C")?;
            eprintln!("\nCancelling current Agent Run...");
            if let Err(error) = controller.cancel(run_id, reason).await {
                tracing::debug!(%error, "Agent Run reached terminal while cancellation was sent");
            }
            Ok(PromptReply::Stopped)
        }
        line = async {
            prompt();
            io::stderr().flush().context("flush CLI prompt")?;
            read_prompt_line().await
        } => Ok(PromptReply::Read(line?)),
    }
}

async fn resolve_cli_request(
    controller: &Arc<AgentController>,
    approval_broker: &Arc<InMemoryHostApprovalBroker>,
    run_id: &RunId,
    request: PendingRequest,
    allow_replies: bool,
) -> anyhow::Result<()> {
    let resolution = match &request.payload {
        PendingRequestPayload::Input { prompt, .. } => {
            if !allow_replies {
                controller
                    .cancel(run_id, "CLI has no reply channel")
                    .await
                    .context("cancel Agent waiting for unavailable input")?;
                return Ok(());
            }
            let PromptReply::Read(answer) = prompt_reply(
                controller,
                run_id,
                "CLI interrupted during input request",
                || {
                    eprintln!("\nInput required:");
                    for item in prompt {
                        eprintln!("{}", display_content(item));
                    }
                    eprint!("> ");
                },
            )
            .await?
            else {
                return Ok(());
            };
            let Some(answer) = answer else {
                controller
                    .cancel(run_id, "CLI input closed during input request")
                    .await
                    .context("cancel Agent after stdin closed")?;
                return Ok(());
            };
            if answer.trim().is_empty() {
                bail!("input response must not be empty")
            }
            RequestResolution::Input {
                content: vec![Content::text(answer)],
            }
        }
        PendingRequestPayload::Approval {
            requested_scope,
            session_approval_scope,
            reason,
            ..
        } => {
            if let Some(grant_ref) = approval_broker
                .approve_if_remembered(&request.request_id, approval_expiry_ms())
                .context("apply remembered Host approval")?
            {
                RequestResolution::Approval {
                    decision: ApprovalDecision::Allow,
                    grant_ref: Some(grant_ref),
                }
            } else if allow_replies {
                let PromptReply::Read(answer) = prompt_reply(
                    controller,
                    run_id,
                    "CLI interrupted during approval",
                    || {
                        eprintln!("\nApproval required: {reason}");
                        eprintln!("Effects: {}", requested_scope.join(", "));
                        if session_approval_scope.is_some() {
                            eprint!("Approve? [y] once / [a] this session / [N] deny ");
                        } else {
                            eprint!("Allow this exact operation? [y/N] ");
                        }
                    },
                )
                .await?
                else {
                    return Ok(());
                };
                let answer = answer
                    .as_deref()
                    .map(str::trim)
                    .map(str::to_ascii_lowercase)
                    .unwrap_or_default();
                let approve_session = session_approval_scope.is_some()
                    && matches!(answer.as_str(), "a" | "always" | "session");
                let approve_once = matches!(answer.as_str(), "y" | "yes");
                if approve_session || approve_once {
                    let grant_ref = if approve_session {
                        approval_broker
                            .approve_for_session(&request.request_id, approval_expiry_ms())
                            .context("remember Host approval for session")?
                    } else {
                        approval_broker
                            .approve(&request.request_id, approval_expiry_ms())
                            .context("issue exact Host approval grant")?
                    };
                    RequestResolution::Approval {
                        decision: ApprovalDecision::Allow,
                        grant_ref: Some(grant_ref),
                    }
                } else {
                    RequestResolution::Approval {
                        decision: ApprovalDecision::Deny,
                        grant_ref: None,
                    }
                }
            } else {
                eprintln!("Approval denied (no reply channel): {reason}");
                RequestResolution::Approval {
                    decision: ApprovalDecision::Deny,
                    grant_ref: None,
                }
            }
        }
        PendingRequestPayload::ExternalAction { .. } => {
            bail!("CLI does not support external action requests")
        }
        _ => bail!("CLI does not support this pending request kind"),
    };
    let command = AgentCommandEnvelope::new(
        CommandId::new(unique_id("cli-request", 0)),
        run_id.clone(),
        Some(request.request_id),
        AgentCommand::ResolveRequest {
            response: resolution,
        },
    )
    .context("build request resolution command")?;
    let ack = controller
        .command(command)
        .await
        .context("resolve Agent request")?;
    match ack.state {
        CommandAckState::Accepted { .. } | CommandAckState::Applied { .. } => Ok(()),
        CommandAckState::Rejected { code, message, .. } => {
            bail!("request resolution was rejected ({code:?}): {message}")
        }
        CommandAckState::Unsupported { feature, .. } => {
            bail!("request resolution is unsupported: {feature}")
        }
        _ => bail!("request resolution returned an unknown acknowledgement state"),
    }
}

fn print_content(body: &ContentBody) -> anyhow::Result<()> {
    match body {
        ContentBody::Inline(serde_json::Value::String(text)) => println!("{text}"),
        ContentBody::Inline(value) => println!("{}", serde_json::to_string_pretty(value)?),
        ContentBody::Artifact(artifact) => {
            println!("{}", serde_json::to_string_pretty(artifact)?)
        }
        other => println!("{}", serde_json::to_string_pretty(other)?),
    }
    Ok(())
}

fn display_content(content: &Content) -> String {
    match &content.body {
        ContentBody::Inline(serde_json::Value::String(text)) => text.clone(),
        body => serde_json::to_string(body).unwrap_or_else(|_| "<unprintable content>".to_owned()),
    }
}

fn unique_id(prefix: &str, sequence: u64) -> String {
    let epoch_nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{prefix}-{}-{epoch_nanos}-{sequence}", std::process::id())
}

fn approval_expiry_ms() -> i64 {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    now_ms.saturating_add(5 * 60 * 1_000)
}

fn select_entry_mode(
    input: Option<String>,
    stdin_is_terminal: bool,
    stdout_is_terminal: bool,
) -> anyhow::Result<EntryMode> {
    if let Some(input) = input {
        return Ok(EntryMode::HeadlessPrompt(input));
    }
    if !stdin_is_terminal {
        return Ok(EntryMode::HeadlessPipe);
    }
    if stdout_is_terminal {
        return Ok(EntryMode::Tui);
    }
    bail!(
        "interactive mode requires a TTY on stdout; pass a prompt or pipe stdin for Headless mode"
    )
}

#[cfg(test)]
#[path = "agent/tool_capability_tests.rs"]
mod tool_capability_tests;

#[cfg(test)]
#[path = "agent/tool_output_budget_tests.rs"]
mod tool_output_budget_tests;

#[cfg(test)]
mod entry_mode_tests {
    use std::path::PathBuf;

    use super::{select_entry_mode, unique_id, CliWorkspaceSet, EntryMode, InputMode};

    #[tokio::test]
    async fn headless_stops_waiting_when_the_provider_stream_loses_continuity() {
        use super::*;
        use orchestral_agent_protocol_testkit::{
            ProviderFixtureFactory, ProviderScenario, ScriptedStatelessFactory, TestProbes,
        };

        let factory = ScriptedStatelessFactory::conformant().unwrap();
        let mut scenario = ProviderScenario::standard(&factory.descriptor()).unwrap();
        scenario.immediate_events.truncate(1);
        let request = scenario.start_request.clone();
        let controller = Arc::new(
            AgentController::new(
                factory.create(scenario, TestProbes::default()),
                request.provider_binding,
            )
            .unwrap(),
        );
        let client = AgentClient::new(controller, request.run.spec.session_id.clone());
        let run_id = request.run.spec.run_id.clone();
        let handle = client
            .start_with_run_id(run_id.clone(), request.run.spec.input)
            .await
            .unwrap();
        let broker = Arc::new(InMemoryHostApprovalBroker::new([7; 32]).unwrap());
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            finish_headless_turn(&client, &broker, handle, None, false, false),
        )
        .await
        .expect("a disconnected provider cannot supply more events")
        .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<AgentControlError>(),
            Some(AgentControlError::ContinuityUnknown(id)) if *id == run_id
        ));
        let view = client.controller().inspect(&run_id).await.unwrap();
        assert_eq!(view.state.status(), AgentRunStatus::Unknown);
        assert!(view.delivery.is_none());
    }

    #[tokio::test]
    async fn failed_recovery_wins_a_race_with_follow_up_input() {
        use super::*;
        use orchestral_agent_protocol_testkit::{
            ProviderFixtureFactory, ProviderScenario, ScriptedStatelessFactory, TestProbes,
        };
        use orchestral_core::agent_protocol::wire::{AgentEvent, AgentFailure};

        let factory = ScriptedStatelessFactory::conformant().unwrap();
        for fails in [true, false] {
            let mut scenario = ProviderScenario::standard(&factory.descriptor()).unwrap();
            if fails {
                scenario.immediate_events[1].payload = AgentEvent::RunFailed {
                    failure: AgentFailure {
                        code: "tool_unknown_effect".into(),
                        message: "unresolved effect".into(),
                        retryable: false,
                        details: Default::default(),
                    },
                };
            }
            let request = scenario.start_request.clone();
            let controller = Arc::new(
                AgentController::new(
                    factory.create(scenario, TestProbes::default()),
                    request.provider_binding,
                )
                .unwrap(),
            );
            let execution = controller.start(request.run).await.unwrap();
            let client = AgentClient::new(controller, execution.session_id);
            // Force termination between the initial inspection and the command.
            let before = client
                .controller()
                .wait_for_terminal(&execution.run_id)
                .await
                .unwrap();
            let handle = client.resume_run(&execution.run_id).await.unwrap();
            let err = handle.steer_text("continue").await.unwrap_err();
            let result = recovery_failure_after_command_error(&handle, err).await;
            if fails {
                assert!(matches!(
                    before.state,
                    AgentRunState::Terminal {
                        terminal: AgentTerminalState::Failed { .. }
                    }
                ));
                assert_eq!(result.unwrap(), before.state);
                let invalid = handle.steer_text("").await.unwrap_err();
                assert!(matches!(
                    recovery_failure_after_command_error(&handle, invalid).await,
                    Err(AgentSdkError::InvalidInput(_))
                ));
            } else {
                // A provider error alone is never authority to resend the input.
                assert!(result.is_err());
            }
            assert_eq!(
                handle.inspect().await.unwrap().last_run_seq,
                before.last_run_seq
            );
        }
    }

    #[test]
    fn input_mode_uses_the_reply_channel_not_headless_output() {
        let prompt = EntryMode::HeadlessPrompt("inspect the project".to_owned());
        assert!(!InputMode::Auto.resolve(&prompt, false).unwrap());
        assert!(InputMode::Auto.resolve(&prompt, true).unwrap());
        assert!(InputMode::Auto.resolve(&EntryMode::Tui, true).unwrap());
        assert!(InputMode::Interactive.resolve(&prompt, false).unwrap());
        assert!(!InputMode::None.resolve(&EntryMode::Tui, true).unwrap());
        assert!(!InputMode::Auto
            .resolve(&EntryMode::HeadlessPipe, false)
            .unwrap());
        assert!(InputMode::Interactive
            .resolve(&EntryMode::HeadlessPipe, false)
            .is_err());
    }

    #[test]
    fn stream_progress_timeout_is_opt_in_and_rejects_invalid_limits_before_connecting() {
        use serde_json::json;
        let build = |config| {
            let backend = serde_json::from_value(json!({
                "name": "local", "kind": "openai", "endpoint": "http://127.0.0.1:1/v1",
                "config": config,
            }))
            .unwrap();
            super::build_model_backend(
                &backend,
                "local-model",
                0.6,
                None,
                8,
                None,
                Default::default(),
            )
            .map(|(backend, _)| backend.stream_progress_timeout())
        };
        let mut config = json!({"auth": "none", "stream_idle_timeout_secs": 10});
        assert_eq!(build(config.clone()).unwrap(), None);
        config["stream_progress_timeout_secs"] = json!(7);
        assert_eq!(
            build(config.clone()).unwrap(),
            Some(std::time::Duration::from_secs(7))
        );
        for invalid in [
            json!(0),
            json!(-1),
            json!("7"),
            json!(1.5),
            json!(null),
            json!(u64::MAX),
        ] {
            config["stream_progress_timeout_secs"] = invalid;
            let error = build(config.clone()).unwrap_err();
            assert!(error.to_string().contains("stream_progress_timeout_secs"));
        }
    }

    #[test]
    fn model_profile_sampling_is_validated_before_connecting() {
        let backend = serde_json::from_value(serde_json::json!({
            "name": "local", "kind": "openai", "endpoint": "http://127.0.0.1:1/v1",
            "config": {"auth": "none"},
        }))
        .unwrap();
        for sampling in [
            serde_json::json!({"top_k": "20"}),
            serde_json::json!({"topk": 20}),
            serde_json::json!({"repetition_penalty": 0}),
        ] {
            let profile = serde_json::from_value(serde_json::json!({
                "name": "local", "backend": "local", "model": "local-model",
                "config": {"sampling": sampling},
            }))
            .unwrap();
            let error = super::build_model_backend(
                &backend,
                "local-model",
                0.6,
                Some(&profile),
                8,
                None,
                Default::default(),
            )
            .err()
            .expect("invalid model sampling must fail before HTTP");
            assert!(format!("{error:#}").contains("sampling"));
        }
    }

    #[test]
    fn model_profile_tool_result_format_defaults_to_text_and_is_strict() {
        let backend = serde_json::from_value(serde_json::json!({
            "name": "local", "kind": "openai", "endpoint": "http://127.0.0.1:1/v1",
            "config": {"auth": "none"},
        }))
        .unwrap();
        let profile = |format| {
            serde_json::from_value(serde_json::json!({
                "name": "local", "backend": "local", "model": "local-model",
                "config": {"tool_result_format": format},
            }))
            .unwrap()
        };
        for format in [
            serde_json::json!("unsupported"),
            serde_json::json!(true),
            serde_json::Value::Null,
        ] {
            let error = super::build_model_backend(
                &backend,
                "local-model",
                0.6,
                Some(&profile(format)),
                8,
                None,
                Default::default(),
            )
            .err()
            .expect("invalid result format must fail before HTTP");
            assert!(format!("{error:#}").contains("tool_result_format"));
        }
        let (_, json_meter) = super::build_model_backend(
            &backend,
            "local-model",
            0.6,
            Some(&profile(serde_json::json!("json"))),
            8,
            None,
            Default::default(),
        )
        .unwrap();
        let (_, yaml_meter) = super::build_model_backend(
            &backend,
            "local-model",
            0.6,
            Some(&profile(serde_json::json!("yaml"))),
            8,
            None,
            Default::default(),
        )
        .unwrap();
        assert_ne!(json_meter.meter_descriptor(), yaml_meter.meter_descriptor());
        let (_, text_meter) = super::build_model_backend(
            &backend,
            "local-model",
            0.6,
            Some(&profile(serde_json::json!("text"))),
            8,
            None,
            Default::default(),
        )
        .unwrap();
        assert_ne!(text_meter.meter_descriptor(), yaml_meter.meter_descriptor());
        assert_ne!(text_meter.meter_descriptor(), json_meter.meter_descriptor());
        let (_, default_meter) = super::build_model_backend(
            &backend,
            "local-model",
            0.6,
            None,
            8,
            None,
            Default::default(),
        )
        .unwrap();
        assert_eq!(
            default_meter.meter_descriptor(),
            text_meter.meter_descriptor()
        );
        let mut omitted_format = profile(serde_json::json!("json"));
        omitted_format
            .config
            .as_object_mut()
            .unwrap()
            .remove("tool_result_format");
        let (_, omitted_meter) = super::build_model_backend(
            &backend,
            "local-model",
            0.6,
            Some(&omitted_format),
            8,
            None,
            Default::default(),
        )
        .unwrap();
        assert_eq!(
            omitted_meter.meter_descriptor(),
            text_meter.meter_descriptor()
        );
    }

    #[test]
    fn cargo_profile_inheritance_is_limited_to_valid_scalars() {
        let settings = super::cargo_profile_settings(|name| {
            Some(
                match name {
                    "CARGO_INCREMENTAL" => "0",
                    "CARGO_PROFILE_DEV_DEBUG" => "line-tables-only",
                    "CARGO_PROFILE_TEST_DEBUG" => "1",
                    other => panic!("unexpected host variable {other}"),
                }
                .to_owned(),
            )
        });
        assert_eq!(settings.len(), 3);
        assert_eq!(settings["CARGO_INCREMENTAL"], "0");
        assert_eq!(settings["CARGO_PROFILE_DEV_DEBUG"], "line-tables-only");
        assert_eq!(settings["CARGO_PROFILE_TEST_DEBUG"], "1");
        for raw in [
            "",
            " 1",
            "2 ",
            "true\n",
            "secret",
            "-C link-arg=x",
            "0; echo",
        ] {
            assert!(super::cargo_profile_settings(|_| Some(raw.into())).is_empty());
        }
        assert!(super::cargo_profile_settings(|_| None).is_empty());
        assert!(
            !super::cargo_profile_settings(|_| Some("2".into())).contains_key("CARGO_INCREMENTAL")
        );
    }

    #[cfg(unix)]
    #[test]
    fn disabling_sandboxed_execution_requires_a_host_execution_ceiling() {
        let mut config = orchestral_core::config::OrchestralConfig::default();
        config.tools.exec.enabled = true;
        config.tools.exec.sandboxed_execution_enabled = false;
        let error = super::configured_exec_host(&config)
            .err()
            .expect("invalid Host policy");
        assert!(error.to_string().contains("allow_host_execution=true"));
        config.tools.exec.allow_host_execution = true;
        config.tools.exec.shell = Some("/bin/sh".to_owned());
        assert!(super::configured_exec_host(&config).unwrap().is_some());
    }

    #[cfg(unix)]
    #[test]
    fn launcher_hint_reports_only_missing_names_with_executable_alternatives() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let root = std::env::temp_dir().join(unique_id("cli-path", 0));
        let first = root.join("private-first");
        let second = root.join("private-second");
        for dir in [&first, &second] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let path = std::env::join_paths([&first, &second]).unwrap();
        let hint = || super::launcher_hint(path.to_str());
        let program = first.join("python3");
        std::fs::write(&program, "#!/bin/sh\nexit 42").unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(hint().is_empty());
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(hint(), " Initial PATH has python3 but no python.");
        symlink(&program, second.join("python")).unwrap();
        assert!(hint().is_empty());
        symlink(&program, first.join("nodejs")).unwrap();
        assert_eq!(hint(), " Initial PATH has nodejs but no node.");
        assert!(super::launcher_hint(None).is_empty());
        for prefix in ["", ".", "relative"] {
            let mixed =
                std::env::join_paths([std::path::Path::new(prefix), first.as_path()]).unwrap();
            assert!(super::launcher_hint(mixed.to_str()).is_empty());
        }
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn command_temp_root_is_stable_external_and_short_enough_for_unix_sockets() {
        let workspace = std::env::temp_dir().join(unique_id("temp-root-workspace", 0));
        std::fs::create_dir(&workspace).unwrap();
        let workspace = std::fs::canonicalize(workspace).unwrap();
        let roots = std::collections::BTreeSet::from([workspace.to_string_lossy().into_owned()]);
        let path = super::command_runtime_temp_root(&roots).unwrap();
        assert_eq!(path, super::command_runtime_temp_root(&roots).unwrap());
        assert!(!path.starts_with(&workspace));
        let manager =
            orchestral_runtime::ProcessSupervisor::new_with_runtime_temp_root(1024, &path).unwrap();
        // Reserve one opaque Run component and one child tool's temp directory.
        let child = manager
            .runtime_temp_root()
            .join("a".repeat(32))
            .join(".tmpabcdef");
        std::fs::create_dir_all(&child).unwrap();
        let listener = std::os::unix::net::UnixListener::bind(child.join("control.sock"))
            .expect("Host prefix must leave room for a Run and child tool's Unix socket");
        drop(listener);
        drop(manager);
        std::fs::remove_dir_all(path).unwrap();
        std::fs::remove_dir(workspace).unwrap();
    }

    #[test]
    fn explicit_prompt_is_always_headless() {
        assert_eq!(
            select_entry_mode(Some("fix it".to_owned()), true, true).unwrap(),
            EntryMode::HeadlessPrompt("fix it".to_owned())
        );
        assert_eq!(
            select_entry_mode(Some("fix it".to_owned()), false, false).unwrap(),
            EntryMode::HeadlessPrompt("fix it".to_owned())
        );
    }

    #[test]
    fn pipe_is_headless_and_interactive_ttys_use_tui() {
        assert_eq!(
            select_entry_mode(None, false, true).unwrap(),
            EntryMode::HeadlessPipe
        );
        assert_eq!(select_entry_mode(None, true, true).unwrap(), EntryMode::Tui);
    }

    #[test]
    fn interactive_stdin_without_terminal_output_is_rejected() {
        let error = select_entry_mode(None, true, false).unwrap_err();
        assert!(error.to_string().contains("requires a TTY on stdout"));
    }

    #[test]
    fn additional_workspace_paths_are_resolved_from_the_primary_workspace() {
        let root = std::env::temp_dir().join(unique_id("orchestral-workspace-set-test", 0));
        let primary = root.join("primary");
        let additional = primary.join("../shared");
        std::fs::create_dir_all(&primary).unwrap();
        std::fs::create_dir_all(&additional).unwrap();

        let workspaces =
            CliWorkspaceSet::resolve(Some(&primary), &[PathBuf::from("../shared")]).unwrap();
        assert_eq!(workspaces.primary, std::fs::canonicalize(&primary).unwrap());
        assert_eq!(
            workspaces.additional,
            [std::fs::canonicalize(&additional).unwrap()]
        );

        std::fs::remove_dir_all(root).unwrap();
    }
}
