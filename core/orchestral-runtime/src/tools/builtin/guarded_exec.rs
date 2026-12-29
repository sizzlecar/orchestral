//! Unified model-facing command execution Tools.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use orchestral_core::agent_protocol::wire::ToolActivityEvidence;
use orchestral_core::config::ShellPipelineExitStatus;
use orchestral_core::tool_protocol::{
    ApprovalPolicy, CapabilityRequest, CapabilitySelector, EffectScope, ModelToolSchema,
    ToolConcurrency, ToolDescriptor, ToolId, ToolIdempotency, ToolInvocation, ToolOperationPlan,
    ToolOperationRisk, ToolOutcome, ToolProtocolError, ToolProtocolErrorCode, ToolRestriction,
};
use serde_json::{json, Map, Value};

use crate::exec_process::{
    ExecInput, ExecPollResult, ExecProcessError, ExecSessionId, ExecSessionStatus, ExecSpawnSpec,
    ExecWaitMode, ExecWaitOptions, ProcessSupervisor,
};
use crate::tool_runtime::{GuardedToolExecution, GuardedToolExecutor, ToolArtifactStore};
use crate::tools::shell_sandbox::{sandbox_command, SandboxNetworkAccess, ShellSandboxPolicy};

use super::support::canonical_roots;

mod observation;
use observation::Observation;
#[cfg(unix)]
mod python_cache;

pub(crate) const EXEC_COMMAND_ID: &str = "orchestral/exec_command/v2";
pub(crate) const WRITE_STDIN_ID: &str = "orchestral/write_stdin/v2";
pub const GUARDED_EXEC_SANDBOX_PROFILE: &str = "orchestral.exec_command.v1";
const DEFAULT_SANDBOX_PERMISSION: &str = "use_default";
const REQUIRE_ESCALATED_PERMISSION: &str = "require_escalated";

/// Immutable Host environment captured when the Agent runtime is composed.
/// Tool calls only receive the intersection with their effective policy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommandEnvironmentSnapshot {
    values: BTreeMap<String, String>,
}

impl CommandEnvironmentSnapshot {
    pub fn capture(names: impl IntoIterator<Item = String>) -> Self {
        Self::from_values(
            names
                .into_iter()
                .filter_map(|name| std::env::var(&name).ok().map(|value| (name, value))),
        )
    }

    pub fn from_values(values: impl IntoIterator<Item = (String, String)>) -> Self {
        Self {
            values: values
                .into_iter()
                .filter(|(name, _)| !name.trim().is_empty())
                .collect(),
        }
    }

    pub fn names(&self) -> BTreeSet<String> {
        self.values.keys().cloned().collect()
    }

    fn filtered(&self, allowed: &BTreeSet<String>) -> BTreeMap<String, String> {
        self.values
            .iter()
            .filter(|(name, _)| allowed.contains(*name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect()
    }
}

// Keep Python imports and py_compile from leaving bytecode alongside user files.
// Never make host-approved processes load bytecode from sandbox-writable storage.
fn default_python_cache(
    environment: &mut BTreeMap<String, String>,
    runtime_temp: &Path,
    host_execution: bool,
) {
    const PREFIX: &str = "PYTHONPYCACHEPREFIX";
    const NO_WRITE: &str = "PYTHONDONTWRITEBYTECODE";
    let configured = |key: &str| {
        environment
            .keys()
            .any(|name| name == key || (cfg!(windows) && name.eq_ignore_ascii_case(key)))
    };
    if host_execution || configured(PREFIX) {
        return;
    }
    // A single build script can regenerate a module between two imports in
    // separate processes. Suppress automatic writes even within that launch.
    if !configured(NO_WRITE) {
        environment.insert(NO_WRITE.to_owned(), "1".to_owned());
    }
    // Explicit compilation still writes bytecode. Isolate it from later
    // launches and from existing timestamp caches in the workspace.
    let cache = runtime_temp.join(format!("pycache-{}", uuid::Uuid::new_v4().simple()));
    environment.insert(PREFIX.to_owned(), cache.to_string_lossy().into_owned());
}

struct CommandArguments<'a> {
    cmd: &'a str,
    requested: bool,
    justification: Option<&'a str>,
    launch: CommandLaunch,
}

#[derive(Clone)]
pub struct GuardedExecCommandExecutor {
    manager: Arc<ProcessSupervisor>,
    output_budget: ProcessOutputBudget,
    primary_workspace: Option<PathBuf>,
    shell: PathBuf,
    pipeline_exit_status: ShellPipelineExitStatus,
    runtime_readable_roots: Vec<PathBuf>,
    runtime_readable_files: Vec<PathBuf>,
    environment: CommandEnvironmentSnapshot,
    sandboxed_execution_enabled: bool,
    full_access: bool,
}

#[derive(Clone)]
pub struct GuardedWriteStdinExecutor {
    manager: Arc<ProcessSupervisor>,
    output_budget: ProcessOutputBudget,
}

/// Keep model-requested paging separate from the Host's capture ceiling.
/// Direct SDK executors without a configured store retain bounded head/tail.
#[derive(Clone, Copy, Default)]
struct ProcessOutputBudget {
    archive_capacity: u64,
}

impl ProcessOutputBudget {
    fn with_store(store: &ToolArtifactStore) -> Self {
        // A JSON escape can require six bytes per source byte. Reserve room
        // for both streams' metadata before relying on a stored page.
        let archive_capacity = if store.inline_output_limit().is_some() {
            store.max_artifact_bytes().saturating_sub(1024) / 6
        } else {
            0
        };
        Self { archive_capacity }
    }

    fn requested_bytes(self, invocation: &ToolInvocation) -> Option<u64> {
        let bytes = invocation.arguments["max_output_tokens"]
            .as_u64()?
            .saturating_mul(4);
        (bytes < self.archive_capacity).then_some(bytes)
    }

    // Smaller previews cannot reliably fit an artifact reference plus process status.
    const MIN_PAGE_BYTES: u64 = 1024;

    fn inline_limit(self, invocation: &ToolInvocation) -> Option<std::num::NonZeroU64> {
        self.requested_bytes(invocation)
            .filter(|bytes| *bytes >= Self::MIN_PAGE_BYTES)
            .and_then(std::num::NonZeroU64::new)
    }

    fn capture(self, invocation: &ToolInvocation, maximum: Option<u64>) -> usize {
        let Some(request) = self.requested_bytes(invocation) else {
            return output_byte_limit(&invocation.arguments, maximum);
        };
        // Verification reads the Host record even when the model asked for a tiny preview.
        let host_limit = maximum.unwrap_or_else(|| request.max(64 * 1024));
        usize::try_from(host_limit.min(self.archive_capacity).max(1)).unwrap_or(usize::MAX)
    }

    fn preview_limit(self, invocation: &ToolInvocation) -> Option<usize> {
        self.requested_bytes(invocation)
            .filter(|bytes| *bytes < Self::MIN_PAGE_BYTES)
            .map(|bytes| bytes as usize)
    }

    fn contract(self) -> Value {
        let mut contract = super::model_output::contract("exec");
        if self.archive_capacity != 0 {
            contract["paged_capture_bytes"] = json!(self.archive_capacity);
        }
        contract
    }
}

impl GuardedExecCommandExecutor {
    pub fn new(
        manager: Arc<ProcessSupervisor>,
        shell: impl Into<PathBuf>,
        runtime_readable_roots: impl IntoIterator<Item = PathBuf>,
        runtime_readable_files: impl IntoIterator<Item = PathBuf>,
        environment: CommandEnvironmentSnapshot,
    ) -> Result<Self, String> {
        let shell = std::fs::canonicalize(shell.into())
            .map_err(|error| format!("canonicalize command shell failed: {error}"))?;
        if !shell.is_file() {
            return Err(format!("command shell is not a file: {}", shell.display()));
        }
        let mut roots = runtime_readable_roots
            .into_iter()
            .filter_map(|root| std::fs::canonicalize(root).ok())
            .filter(|root| root.is_dir())
            .collect::<BTreeSet<_>>();
        if let Some(parent) = shell.parent() {
            roots.insert(parent.to_path_buf());
        }
        let files = runtime_readable_files
            .into_iter()
            .filter_map(|file| std::fs::canonicalize(file).ok())
            .filter(|file| file.is_file())
            .collect::<BTreeSet<_>>();
        Ok(Self {
            manager,
            output_budget: ProcessOutputBudget::default(),
            primary_workspace: None,
            shell,
            pipeline_exit_status: ShellPipelineExitStatus::default(),
            runtime_readable_roots: roots.into_iter().collect(),
            runtime_readable_files: files.into_iter().collect(),
            environment,
            sandboxed_execution_enabled: true,
            full_access: false,
        })
    }

    /// Enable paged command output. Use the same store as the registering
    /// runtime and expose its session-scoped artifact reader to the model.
    pub fn with_output_artifacts(mut self, store: &ToolArtifactStore) -> Self {
        self.output_budget = ProcessOutputBudget::with_store(store);
        self
    }

    /// Bind omitted and relative workdirs to the Host's canonical primary
    /// workspace. This grants no access. Without a binding, multiple writable
    /// roots require an explicit absolute workdir.
    pub fn with_primary_workspace(mut self, primary: PathBuf) -> Self {
        self.primary_workspace = Some(primary);
        self
    }

    /// Restrict this executor to explicit, approved Host execution when false.
    /// No request silently escalates because the workspace sandbox is disabled.
    pub fn with_sandboxed_execution_enabled(mut self, enabled: bool) -> Self {
        self.sandboxed_execution_enabled = enabled;
        self
    }

    /// Authorize default commands to execute directly on the Host without
    /// sandbox wrapping or interactive escalation prompts when the Host
    /// permission preset is Full Access.
    pub fn with_full_access(mut self, enabled: bool) -> Self {
        self.full_access = enabled;
        self
    }

    /// Select pipeline status behavior without changing the configured shell.
    /// Auto (the default) enables pipefail for Bash/Zsh only. Requiring pipefail
    /// on another shell fails during Host composition, before any command runs.
    pub fn with_pipeline_exit_status(
        mut self,
        policy: ShellPipelineExitStatus,
    ) -> Result<Self, String> {
        if policy == ShellPipelineExitStatus::Pipefail && !shell_supports_pipefail(&self.shell) {
            return Err(format!(
                "pipeline_exit_status=pipefail requires Bash or Zsh; configured shell is {}. Select Bash/Zsh or use auto/native",
                self.shell.display()
            ));
        }
        self.pipeline_exit_status = policy;
        Ok(self)
    }

    /// Whether the executor explicitly enables pipefail. Native shell startup
    /// options are preserved when this is false.
    pub fn enables_pipefail(&self) -> bool {
        pipeline_uses_pipefail(&self.shell, self.pipeline_exit_status)
    }

    fn requested_host_execution(&self, arguments: &Value) -> Result<bool, ToolOutcome> {
        let requested = requested_host_execution(arguments)?;
        if !self.sandboxed_execution_enabled && !requested {
            return Err(rejected(
                "exec_default_sandbox_disabled",
                "This Host offers only approved command execution; explicitly request sandbox_permissions='require_escalated' with a justification",
            ));
        }
        Ok(requested)
    }

    // Keep semantic argument validation separate from permission and path
    // resolution. A rejected group must be replayable without I/O.
    fn command_arguments<'a>(
        &self,
        arguments: &'a Value,
    ) -> Result<CommandArguments<'a>, ToolOutcome> {
        let cmd = arguments
            .get("cmd")
            .and_then(Value::as_str)
            .filter(|cmd| !cmd.trim().is_empty())
            .ok_or_else(|| rejected("exec_command_missing", "cmd must be a non-empty string"))?;
        if cmd.contains('\0') {
            return Err(rejected(
                "exec_command_invalid",
                "cmd cannot contain a NUL byte",
            ));
        }
        validate_workdir_argument(arguments.get("workdir"))?;
        let requested = self.requested_host_execution(arguments)?;
        let justification = escalation_justification(arguments, requested && !self.full_access)?;
        let launch = CommandLaunch::parse(arguments)?;
        Ok(CommandArguments {
            cmd,
            requested,
            justification,
            launch,
        })
    }

    fn workspace_roots(&self, roots: &BTreeSet<String>) -> Result<Vec<PathBuf>, String> {
        let temp_root = self.manager.runtime_temp_root();
        let roots = canonical_roots(
            &roots
                .iter()
                .filter(|root| Path::new(root.as_str()) != temp_root)
                .cloned()
                .collect(),
        )?;
        if roots
            .iter()
            .any(|root| temp_root.starts_with(root) || root.starts_with(temp_root))
        {
            return Err("Host runtime temp root must be separate from workspace roots".into());
        }
        Ok(roots)
    }
}

impl GuardedWriteStdinExecutor {
    pub fn new(manager: Arc<ProcessSupervisor>) -> Self {
        Self {
            manager,
            output_budget: ProcessOutputBudget::default(),
        }
    }

    /// Enable paged observations using the registering runtime's artifact store.
    pub fn with_output_artifacts(mut self, store: &ToolArtifactStore) -> Self {
        self.output_budget = ProcessOutputBudget::with_store(store);
        self
    }
}

#[async_trait]
impl GuardedToolExecutor for GuardedExecCommandExecutor {
    fn validate_batch_arguments(&self, arguments: &Value) -> Result<(), ToolProtocolError> {
        self.command_arguments(arguments)
            .map(|_| ())
            .map_err(|outcome| {
                let message = match outcome {
                    ToolOutcome::Rejected { message, .. } => message,
                    _ => "Invalid command arguments".into(),
                };
                ToolProtocolError::new(ToolProtocolErrorCode::SchemaViolation, message)
            })
    }

    fn isolated_workspace_inspection(
        &self,
        invocation: &ToolInvocation,
        plan: &ToolOperationPlan,
    ) -> bool {
        // Routine here means the planner and executor both require the
        // workspace read-only sandbox. Never overlap interactive sessions,
        // early returns, explicit escalation, or Host execution.
        let args = &invocation.arguments;
        self.sandboxed_execution_enabled
            && !self.full_access
            && plan.risk == ToolOperationRisk::Routine
            && !plan
                .required_capabilities
                .requires(EffectScope::HostExecution)
            && !plan.required_capabilities.requires(EffectScope::Network)
            && args.get("session").is_none()
            && DIRECT_LAUNCH_CONTROLS
                .iter()
                .all(|key| args.get(key).is_none())
    }

    fn hidden_model_arguments(&self) -> &'static [&'static str] {
        DIRECT_LAUNCH_CONTROLS
    }

    fn model_output_contract(&self) -> Value {
        self.output_budget.contract()
    }

    fn inline_output_budget(&self, invocation: &ToolInvocation) -> Option<std::num::NonZeroU64> {
        self.output_budget.inline_limit(invocation)
    }

    fn project_model_output(&self, invocation: &ToolInvocation, output: &Value) -> Value {
        super::model_output::exec_for_command(
            output,
            invocation.arguments["cmd"].as_str(),
            self.output_budget.preview_limit(invocation),
        )
    }

    fn artifact_summary(&self, output: &Value, max_chars: usize) -> Option<String> {
        super::model_output::exec_summary(output, max_chars)
    }

    fn planning_contract(&self) -> Value {
        let mut contract = json!({
            "contract": "orchestral.exec-command-operation-planner/v18",
            "sandboxed_execution_enabled": self.sandboxed_execution_enabled,
            "shell": self.shell,
            "pipeline_exit_status": self.pipeline_exit_status,
            "enables_pipefail": self.enables_pipefail(),
            "runtime_readable_roots": self.runtime_readable_roots,
            "runtime_readable_files": self.runtime_readable_files,
            "environment_names": self.environment.names(),
            "runtime_temp_root": self.manager.runtime_temp_root(),
        });
        if let Some(primary) = &self.primary_workspace {
            contract["primary_workspace"] = json!(primary.as_os_str().as_encoded_bytes());
        }
        if self.full_access {
            contract["full_access"] = json!(true);
        }
        contract
    }

    fn activity_evidence(
        &self,
        invocation: &ToolInvocation,
        _outcome: Option<&ToolOutcome>,
    ) -> Vec<ToolActivityEvidence> {
        invocation
            .arguments
            .get("cmd")
            .and_then(Value::as_str)
            .filter(|command| !command.trim().is_empty())
            .map(display_command)
            .map(|command| ToolActivityEvidence::Command { command })
            .into_iter()
            .collect()
    }

    fn plan_operation(
        &self,
        invocation: &ToolInvocation,
        descriptor: &ToolDescriptor,
        effective_policy: &orchestral_core::tool_protocol::EffectiveToolPolicy,
    ) -> Result<ToolOperationPlan, ToolOutcome> {
        let CommandArguments {
            cmd,
            requested: explicitly_requested_host_execution,
            justification,
            launch,
        } = self.command_arguments(&invocation.arguments)?;
        let readable_roots = self
            .workspace_roots(&effective_policy.bounds().filesystem.readable_roots)
            .map_err(|message| rejected("exec_read_root_invalid", message))?;
        let writable_roots = self
            .workspace_roots(&effective_policy.bounds().filesystem.writable_roots)
            .map_err(|message| rejected("exec_write_root_invalid", message))?;
        if readable_roots.is_empty() || writable_roots.is_empty() {
            return Err(rejected(
                "exec_workspace_denied",
                "exec_command requires readable and writable workspace roots",
            ));
        }
        let (host_execution, sandboxed_cwd, implicit_escalation_reason) =
            if self.full_access || explicitly_requested_host_execution {
                (true, None, None)
            } else {
                match resolve_workdir(
                    invocation.arguments.get("workdir"),
                    self.primary_workspace.as_deref(),
                    &writable_roots,
                ) {
                    Ok(cwd) => (false, Some(cwd), None),
                    Err(WorkdirResolutionError::Outside(cwd)) => (
                        true,
                        None,
                        Some(format!(
                            "Requested workdir is outside the configured workspace roots: {}",
                            cwd.display()
                        )),
                    ),
                    Err(WorkdirResolutionError::Invalid(message)) => {
                        return Err(rejected("exec_workdir_invalid", message));
                    }
                }
            };
        if host_execution
            && !effective_policy
                .bounds()
                .allowed_effects
                .contains(&EffectScope::HostExecution)
        {
            // A bad directory can require Host execution even without an
            // escalation request. Explain the argument without disclosing the
            // resolved target of a link outside the workspace.
            let message = if implicit_escalation_reason.is_some() {
                let hint = workdir_hint(self.primary_workspace.as_deref(), &writable_roots);
                format!("Requested workdir resolves outside the permitted workspace roots. Host execution is disabled.{hint}")
            } else {
                "Host configuration does not permit execution outside the default sandbox"
                    .to_owned()
            };
            return Err(rejected("exec_host_execution_denied", message));
        };
        let classification = classify_command(cmd);
        let interactive = launch.tty || launch.stdin_open;
        let strictly_read_only = classification.read_only && !interactive;
        let mut required_capabilities = CapabilityRequest::from_effects(BTreeSet::from([
            EffectScope::Process,
            EffectScope::FilesystemRead,
            // Even a read-only command needs the Host-owned runtime temp
            // directory. The executor grants no workspace write access for
            // this class of operation.
            EffectScope::FilesystemWrite,
        ]));
        required_capabilities.insert_resource(
            EffectScope::Process,
            CapabilitySelector::Exact(self.shell.to_string_lossy().into_owned()),
        );
        if let Some(cwd) = &sandboxed_cwd {
            required_capabilities.insert_resource(
                EffectScope::FilesystemRead,
                CapabilitySelector::Exact(cwd.to_string_lossy().into_owned()),
            );
        }
        if !effective_policy
            .bounds()
            .environment
            .allowed_variables
            .is_empty()
        {
            required_capabilities
                .effects
                .insert(EffectScope::EnvironmentRead);
        }
        if host_execution {
            // Host execution intentionally leaves the default OS sandbox. Its
            // broad authority is represented explicitly instead of silently
            // widening workspace selectors during execution.
            required_capabilities
                .effects
                .insert(EffectScope::HostExecution);
            required_capabilities.insert_resource(
                EffectScope::FilesystemRead,
                CapabilitySelector::Unrestricted,
            );
            required_capabilities.insert_resource(
                EffectScope::FilesystemWrite,
                CapabilitySelector::Unrestricted,
            );
            required_capabilities
                .insert_resource(EffectScope::Network, CapabilitySelector::Unrestricted);
            required_capabilities.insert_resource(
                EffectScope::ExternalSideEffect,
                CapabilitySelector::Unrestricted,
            );
        } else if classification.network {
            let network = &effective_policy.bounds().network;
            if network.allow_unrestricted {
                required_capabilities
                    .insert_resource(EffectScope::Network, CapabilitySelector::Unrestricted);
            } else if network.allowed_targets.is_empty() {
                return Err(rejected(
                    "exec_network_denied",
                    "Host configuration does not permit network access for this command",
                ));
            } else {
                for target in &network.allowed_targets {
                    required_capabilities.insert_resource(
                        EffectScope::Network,
                        CapabilitySelector::Exact(target.clone()),
                    );
                }
            }
            required_capabilities.insert_resource(
                EffectScope::ExternalSideEffect,
                CapabilitySelector::Unrestricted,
            );
        }
        // Runtime/toolchain roots are sealed Host dependencies captured by
        // this executor's planning contract. They are not invocation-selected
        // authority and therefore do not belong in the user's per-operation
        // lease. The sandbox still materializes those fixed read-only roots.
        if !host_execution {
            for root in &readable_roots {
                required_capabilities.insert_resource(
                    EffectScope::FilesystemRead,
                    CapabilitySelector::Subtree(root.to_string_lossy().into_owned()),
                );
            }
            if !strictly_read_only {
                for root in &writable_roots {
                    required_capabilities.insert_resource(
                        EffectScope::FilesystemWrite,
                        CapabilitySelector::Subtree(root.to_string_lossy().into_owned()),
                    );
                }
            }
            let runtime_temp = self.manager.runtime_temp_path(&invocation.run_id);
            for effect in [EffectScope::FilesystemRead, EffectScope::FilesystemWrite] {
                required_capabilities.insert_resource(
                    effect,
                    CapabilitySelector::Subtree(runtime_temp.to_string_lossy().into_owned()),
                );
            }
        }
        for name in &effective_policy.bounds().environment.allowed_variables {
            required_capabilities.insert_resource(
                EffectScope::EnvironmentRead,
                CapabilitySelector::Exact(name.clone()),
            );
        }
        let risk = if classification.destructive {
            ToolOperationRisk::Destructive
        } else if host_execution || classification.network {
            ToolOperationRisk::Elevated
        } else if strictly_read_only {
            ToolOperationRisk::Routine
        } else {
            ToolOperationRisk::Elevated
        };
        let summary = if host_execution {
            host_execution_summary(
                &invocation.arguments,
                cmd,
                justification
                    .or(implicit_escalation_reason.as_deref())
                    .unwrap_or("Host execution requested"),
            )
        } else {
            format!("Execute in workspace sandbox: {}", display_command(cmd))
        };
        let operation = ToolOperationPlan {
            required_capabilities,
            risk,
            session_approval_scope: None,
            summary,
        };
        operation
            .validate_envelope(&descriptor.effect_scopes)
            .map_err(|error| rejected("exec_operation_invalid", error.message))?;
        Ok(operation)
    }

    fn approval_summary(&self, invocation: &ToolInvocation) -> String {
        let cmd = invocation
            .arguments
            .get("cmd")
            .and_then(Value::as_str)
            .unwrap_or("<invalid-command>");
        if requested_host_execution(&invocation.arguments).unwrap_or(false) {
            let reason = invocation
                .arguments
                .get("justification")
                .and_then(Value::as_str)
                .unwrap_or("No justification supplied");
            host_execution_summary(&invocation.arguments, cmd, reason)
        } else {
            format!("Execute in workspace sandbox: {}", display_command(cmd))
        }
    }

    async fn execute(&self, execution: GuardedToolExecution) -> ToolOutcome {
        if execution.cancellation.is_cancelled() {
            return ToolOutcome::Cancelled;
        }
        let explicitly_requested_host_execution =
            match self.requested_host_execution(&execution.invocation.arguments) {
                Ok(value) => value,
                Err(outcome) => return outcome,
            };
        if let Err(outcome) = escalation_justification(
            &execution.invocation.arguments,
            explicitly_requested_host_execution && !self.full_access,
        ) {
            return outcome;
        }
        let host_execution = execution
            .operation
            .required_capabilities
            .requires(EffectScope::HostExecution);
        if (self.full_access || explicitly_requested_host_execution) && !host_execution {
            return rejected(
                "exec_operation_mismatch",
                "planned execution no longer matches the invocation's Host execution request",
            );
        }
        if host_execution
            && (!host_execution_capabilities_are_complete(execution.lease.granted())
                || (!execution.lease.was_approved() && !self.full_access))
        {
            return rejected(
                "exec_escalation_not_approved",
                "Host execution requires an exact verified approval capability",
            );
        }
        let bounds = execution.effective_policy.bounds();
        if !host_execution
            && (!bounds.sandbox.required
                || !bounds
                    .sandbox
                    .allowed_profiles
                    .contains(GUARDED_EXEC_SANDBOX_PROFILE))
        {
            return rejected(
                "exec_sandbox_denied",
                "effective policy does not authorize the exec_command sandbox profile",
            );
        }
        if !bounds.process.interactive.enabled || !bounds.process.interactive.allow_child_processes
        {
            return rejected(
                "exec_interactive_policy_denied",
                "effective policy does not authorize interactive commands and sandboxed descendants",
            );
        }
        let shell_identity = self.shell.to_string_lossy().into_owned();
        if !bounds
            .process
            .interactive
            .command_shells
            .contains(&shell_identity)
        {
            return rejected(
                "exec_shell_denied",
                "Host command shell is outside the effective process policy",
            );
        }
        let Some(cmd) = execution
            .invocation
            .arguments
            .get("cmd")
            .and_then(Value::as_str)
            .filter(|cmd| !cmd.trim().is_empty())
        else {
            return rejected("exec_command_missing", "cmd must be a non-empty string");
        };
        let readable_roots = match self.workspace_roots(&bounds.filesystem.readable_roots) {
            Ok(roots) if !roots.is_empty() => roots,
            Ok(_) => return rejected("exec_read_root_denied", "no readable workspace root"),
            Err(message) => return rejected("exec_read_root_invalid", message),
        };
        let writable_roots = match self.workspace_roots(&bounds.filesystem.writable_roots) {
            Ok(roots) if !roots.is_empty() => roots,
            Ok(_) => return rejected("exec_write_root_denied", "no writable workspace root"),
            Err(message) => return rejected("exec_write_root_invalid", message),
        };
        let cwd = match if host_execution {
            resolve_command_directory(
                execution.invocation.arguments.get("workdir"),
                self.primary_workspace.as_deref(),
                &writable_roots,
            )
        } else {
            resolve_workdir(
                execution.invocation.arguments.get("workdir"),
                self.primary_workspace.as_deref(),
                &writable_roots,
            )
            .map_err(WorkdirResolutionError::into_message)
        } {
            Ok(cwd) => cwd,
            Err(message) => return rejected("exec_workdir_invalid", message),
        };
        let runtime_temp = match self.manager.prepare_runtime_temp(
            &execution.invocation.run_id,
            execution.run_cancellation.clone(),
        ) {
            Ok(path) => path,
            Err(error) => return exec_error(error),
        };
        let launch = match CommandLaunch::parse(&execution.invocation.arguments) {
            Ok(launch) => launch,
            Err(outcome) => return outcome,
        };
        let CommandLaunch {
            tty,
            stdin_open,
            mode,
            ..
        } = launch;
        let classification = classify_command(cmd);
        let strictly_read_only = classification.read_only && !tty && !stdin_open;
        let expected_risk = if classification.destructive {
            ToolOperationRisk::Destructive
        } else if host_execution || classification.network {
            ToolOperationRisk::Elevated
        } else if strictly_read_only {
            ToolOperationRisk::Routine
        } else {
            ToolOperationRisk::Elevated
        };
        if execution.operation.risk != expected_risk {
            return rejected(
                "exec_operation_mismatch",
                "planned command risk no longer matches the executable sandbox profile",
            );
        }
        let mut environment = if execution
            .lease
            .granted()
            .requires(EffectScope::EnvironmentRead)
        {
            self.environment
                .filtered(&bounds.environment.allowed_variables)
        } else {
            BTreeMap::new()
        };
        #[cfg(unix)]
        let stdlib = if host_execution {
            None
        } else {
            python_cache::library(
                cmd,
                &environment,
                &self.runtime_readable_roots,
                &readable_roots,
                &writable_roots,
                self.manager.runtime_temp_root(),
            )
        };
        // Declared inputs are sampled before launch. With no declaration,
        // use the first guarded observation as a workdir baseline so a test
        // creating its own report cannot invalidate itself.
        let declared = execution.invocation.arguments.get("check_inputs").is_some();
        let capture_scope = || async {
            if !tty
                && !stdin_open
                && execution
                    .lease
                    .granted()
                    .requires(EffectScope::FilesystemRead)
            {
                crate::tool_runtime::test_command::inputs::CheckSnapshot::launch(
                    &cwd,
                    &readable_roots,
                    &execution.invocation.arguments,
                    execution.invocation.call_id.as_str(),
                )
                .await
            } else {
                None
            }
        };
        let mut check_snapshot = if declared {
            capture_scope().await
        } else {
            None
        };
        let (program, args, sandbox_environment, backend_starts_new_session, backend) =
            if host_execution {
                (
                    shell_identity,
                    shell_arguments(&self.shell, cmd, self.pipeline_exit_status),
                    BTreeMap::new(),
                    false,
                    "host-approved".to_owned(),
                )
            } else {
                let mut sandbox_writes = if strictly_read_only {
                    Vec::new()
                } else {
                    writable_roots
                };
                sandbox_writes.push(runtime_temp.clone());
                let network = match sandbox_network_access(execution.lease.granted()) {
                    Ok(network) => network,
                    Err(outcome) => return outcome,
                };
                let mut sandbox_reads = readable_roots.clone();
                sandbox_reads.extend(self.runtime_readable_roots.iter().cloned());
                sandbox_reads.push(runtime_temp.clone());
                sandbox_reads.sort();
                sandbox_reads.dedup();
                let sandboxed = match sandbox_command(
                    shell_identity,
                    shell_arguments(&self.shell, cmd, self.pipeline_exit_status),
                    &cwd,
                    &ShellSandboxPolicy {
                        readable_roots: sandbox_reads,
                        readable_files: self.runtime_readable_files.clone(),
                        writable_roots: sandbox_writes,
                        allow_child_processes: true,
                        allow_host_ui: false,
                        launcher_programs: vec![self.shell.clone()],
                        network,
                        linux_bwrap_path: None,
                    },
                ) {
                    Ok(command) => command,
                    Err(message) => return failed("exec_sandbox_setup", message, false),
                };
                (
                    sandboxed.program,
                    sandboxed.args,
                    sandboxed.env.into_iter().collect::<BTreeMap<_, _>>(),
                    sandboxed.backend_starts_new_session,
                    sandboxed.backend.to_owned(),
                )
            };
        environment.extend(sandbox_environment);
        #[cfg(unix)]
        let stdlib = stdlib.filter(|_| python_cache::use_defaults(&environment));
        default_python_cache(&mut environment, &runtime_temp, host_execution);
        #[cfg(unix)]
        if let Some(stdlib) = stdlib {
            python_cache::reuse_stdlib(&stdlib, &environment, &runtime_temp);
        }
        let runtime_temp = runtime_temp.to_string_lossy().into_owned();
        for name in ["TMPDIR", "TMP", "TEMP"] {
            environment.insert(name.to_owned(), runtime_temp.clone());
        }
        environment.insert("TMPPREFIX".to_owned(), format!("{runtime_temp}/zsh"));
        let wait = launch.wait(&execution.invocation.arguments, bounds.max_timeout_ms);
        let max_output_bytes = self
            .output_budget
            .capture(&execution.invocation, bounds.max_output_bytes);
        let stdin = if stdin_open {
            std::process::Stdio::piped()
        } else {
            std::process::Stdio::null()
        };
        let session_id = match self
            .manager
            .spawn_named(
                ExecSpawnSpec {
                    run_id: execution.invocation.run_id.clone(),
                    program,
                    args,
                    cwd: cwd.clone(),
                    environment,
                    tty,
                    backend_starts_new_session,
                    operation: execution.operation.clone(),
                },
                stdin,
                execution.invocation.arguments["session"]["label"].as_str(),
            )
            .await
        {
            Ok(session_id) => session_id,
            Err(error) => return exec_error(error),
        };

        let manager = Arc::downgrade(&self.manager);
        let run_id = execution.invocation.run_id.clone();
        let cancellation = execution.cancellation.clone();
        tokio::spawn(async move {
            cancellation.cancelled().await;
            if let Some(manager) = manager.upgrade() {
                let _ = manager.close(&run_id, session_id).await;
            }
        });

        let output_wait = (mode == ExecWaitMode::Output).then(Instant::now);
        let result = match self
            .manager
            .poll_with_stream_position(
                &execution.invocation.run_id,
                session_id,
                None,
                ExecWaitOptions {
                    duration: observation_window(wait.duration, execution.deadline),
                    mode,
                    yield_requested: execution.yield_requested.clone(),
                },
                &execution.cancellation,
                wait.idle_limit,
            )
            .await
        {
            Ok((result, _)) => result,
            Err(ExecProcessError::Cancelled) => {
                let _ = self
                    .manager
                    .close(&execution.invocation.run_id, session_id)
                    .await;
                return ToolOutcome::Cancelled;
            }
            Err(error) => return exec_error(error),
        };
        let mut output = render_result(
            result,
            session_id,
            max_output_bytes,
            &backend,
            output_wait.map(|start| start.elapsed()),
        );
        observation::attach_summary(
            &mut output,
            &self.manager,
            &execution.invocation.run_id,
            session_id,
        );
        if !declared {
            check_snapshot = capture_scope().await;
        }
        if let Some(scope) = check_snapshot {
            output["check_snapshot"] = json!(scope);
        }
        ToolOutcome::Completed {
            output: output.into(),
        }
    }
}

pub(crate) fn session_input(arguments: &Value) -> Result<Option<ExecInput<'_>>, ToolOutcome> {
    let chars = match arguments.get("chars") {
        Some(Value::String(input)) => input.as_str(),
        Some(_) => return Err(rejected("exec_input_invalid", "chars must be a string")),
        None => "",
    };
    let close_stdin = match arguments.get("close_stdin") {
        Some(Value::Bool(value)) => *value,
        Some(_) => {
            return Err(rejected(
                "exec_input_invalid",
                "close_stdin must be a boolean",
            ))
        }
        None => false,
    };
    Ok((close_stdin || !chars.is_empty()).then_some(ExecInput { chars, close_stdin }))
}

fn input_summary(session_id: u64, input: Option<ExecInput<'_>>) -> String {
    match input {
        None => format!("Poll exec session {session_id}"),
        Some(ExecInput {
            chars: "",
            close_stdin: true,
        }) => format!("Close stdin for exec session {session_id}"),
        Some(input) => {
            let action = if input.close_stdin {
                "Send final input and close stdin for"
            } else {
                "Send input to"
            };
            format!(
                "{action} exec session {session_id}: {}",
                display_payload(input.chars)
            )
        }
    }
}

#[async_trait]
impl GuardedToolExecutor for GuardedWriteStdinExecutor {
    fn validate_batch_arguments(&self, arguments: &Value) -> Result<(), ToolProtocolError> {
        Observation::parse(arguments)
            .and_then(|query| {
                if query.is_none() && arguments["session_id"].as_u64().is_none() {
                    return Err(rejected(
                        "exec_session_missing",
                        "Provide a session_id or process action",
                    ));
                }
                Ok(())
            })
            .map_err(|error| {
                let message = match error {
                    ToolOutcome::Rejected { message, .. } => message,
                    _ => "Invalid process arguments".into(),
                };
                ToolProtocolError::new(ToolProtocolErrorCode::SchemaViolation, message)
            })
    }

    fn model_output_contract(&self) -> Value {
        self.output_budget.contract()
    }

    fn inline_output_budget(&self, invocation: &ToolInvocation) -> Option<std::num::NonZeroU64> {
        self.output_budget.inline_limit(invocation)
    }

    fn project_model_output(&self, invocation: &ToolInvocation, output: &Value) -> Value {
        super::model_output::exec_for_command(
            output,
            None,
            self.output_budget.preview_limit(invocation),
        )
    }

    fn artifact_summary(&self, output: &Value, max_chars: usize) -> Option<String> {
        super::model_output::exec_summary(output, max_chars)
    }

    fn planning_contract(&self) -> Value {
        json!({
            "contract": "orchestral.write-stdin-operation-planner/v5"
        })
    }

    fn plan_operation(
        &self,
        invocation: &ToolInvocation,
        descriptor: &ToolDescriptor,
        _effective_policy: &orchestral_core::tool_protocol::EffectiveToolPolicy,
    ) -> Result<ToolOperationPlan, ToolOutcome> {
        if let Some(query) = Observation::parse(&invocation.arguments)? {
            let operation = ToolOperationPlan {
                required_capabilities: CapabilityRequest::from_effects(BTreeSet::from([
                    EffectScope::Process,
                ])),
                risk: ToolOperationRisk::Routine,
                session_approval_scope: None,
                summary: query.summary(),
            };
            operation
                .validate_envelope(&descriptor.effect_scopes)
                .map_err(|error| rejected("exec_operation_invalid", error.message))?;
            return Ok(operation);
        }
        let Some(session_id) = invocation
            .arguments
            .get("session_id")
            .and_then(Value::as_u64)
        else {
            return Err(rejected(
                "exec_session_missing",
                "session_id must be a positive integer",
            ));
        };
        let input = session_input(&invocation.arguments)?;
        let has_input = input.is_some();
        let session_id = ExecSessionId::new(session_id)
            .map_err(|error| rejected("exec_session_invalid", error.to_string()))?;
        let snapshot = self
            .manager
            .snapshot(&invocation.run_id, session_id)
            .map_err(|error| rejected("exec_session_unavailable", error.to_string()))?;
        if snapshot.tty && input.is_some_and(|input| input.close_stdin) {
            return Err(rejected(
                "exec_input_invalid",
                "close_stdin requires a pipe",
            ));
        }
        let session_is_running = snapshot.status == ExecSessionStatus::Running;
        let session_has_exited = matches!(snapshot.status, ExecSessionStatus::Exited { .. });
        if has_input && !session_is_running && !session_has_exited {
            return Err(rejected(
                "exec_session_terminal",
                "cannot send input because the exec session is no longer running",
            ));
        }
        let origin = snapshot.operation;
        // Input can trigger only the authority already held by this exact
        // supervised process. A pure poll, including observation after an exit
        // race, cannot trigger new process behavior.
        let input_will_be_delivered = has_input && session_is_running;
        let required_capabilities = if input_will_be_delivered {
            origin.required_capabilities
        } else {
            CapabilityRequest::from_effects(BTreeSet::from([EffectScope::Process]))
        };
        let operation = ToolOperationPlan {
            required_capabilities,
            risk: if input_will_be_delivered {
                origin.risk
            } else {
                ToolOperationRisk::Routine
            },
            session_approval_scope: None,
            summary: if has_input && session_has_exited {
                format!(
                    "Read final output from exited exec session {}; requested input will not be delivered",
                    session_id.get()
                )
            } else {
                input_summary(session_id.get(), input)
            },
        };
        operation
            .validate_envelope(&descriptor.effect_scopes)
            .map_err(|error| rejected("exec_operation_invalid", error.message))?;
        Ok(operation)
    }

    fn approval_summary(&self, invocation: &ToolInvocation) -> String {
        if let Ok(Some(query)) = Observation::parse(&invocation.arguments) {
            return query.summary();
        }
        let session_id = invocation
            .arguments
            .get("session_id")
            .and_then(Value::as_u64)
            .unwrap_or_default();
        match session_input(&invocation.arguments) {
            Ok(input) => input_summary(session_id, input),
            Err(_) => format!("Invalid input for exec session {session_id}"),
        }
    }

    async fn execute(&self, execution: GuardedToolExecution) -> ToolOutcome {
        if execution.cancellation.is_cancelled() {
            return ToolOutcome::Cancelled;
        }
        let bounds = execution.effective_policy.bounds();
        match Observation::parse(&execution.invocation.arguments) {
            Ok(Some(query)) => {
                return match query.execute(self, &execution).await {
                    Ok(output) => ToolOutcome::Completed {
                        output: output.into(),
                    },
                    Err(error) => exec_error(error),
                }
            }
            Err(error) => return error,
            Ok(None) => {}
        }
        let Some(raw_session_id) = execution
            .invocation
            .arguments
            .get("session_id")
            .and_then(Value::as_u64)
        else {
            return rejected(
                "exec_session_missing",
                "session_id must be a positive integer",
            );
        };
        let session_id = match ExecSessionId::new(raw_session_id) {
            Ok(session_id) => session_id,
            Err(error) => return rejected("exec_session_invalid", error.to_string()),
        };
        let input = match session_input(&execution.invocation.arguments) {
            Ok(input) => input,
            Err(outcome) => return outcome,
        };
        let snapshot = match self
            .manager
            .snapshot(&execution.invocation.run_id, session_id)
        {
            Ok(snapshot) => snapshot,
            Err(error) => return exec_error(error),
        };
        let mode = match wait_mode(
            &execution.invocation.arguments,
            snapshot.tty,
            input.is_some_and(|input| !input.close_stdin),
        ) {
            Ok(mode) => mode,
            Err(outcome) => return outcome,
        };
        let wait = poll_wait(&execution.invocation.arguments, bounds.max_timeout_ms, mode);
        let max_output_bytes = self
            .output_budget
            .capture(&execution.invocation, bounds.max_output_bytes);
        let output_wait = (mode == ExecWaitMode::Output).then(Instant::now);
        match self
            .manager
            .poll_with_stream_position(
                &execution.invocation.run_id,
                session_id,
                input,
                ExecWaitOptions {
                    duration: observation_window(wait, execution.deadline),
                    mode,
                    yield_requested: execution.yield_requested.clone(),
                },
                &execution.cancellation,
                None,
            )
            .await
        {
            Ok((result, continued)) => {
                let mut output = render_result(
                    result,
                    session_id,
                    max_output_bytes,
                    "existing_session",
                    output_wait.map(|start| start.elapsed()),
                );
                observation::attach_summary(
                    &mut output,
                    &self.manager,
                    &execution.invocation.run_id,
                    session_id,
                );
                if continued.stdout {
                    output["stdout_continued"] = Value::Bool(true);
                }
                if continued.stderr {
                    output["stderr_continued"] = Value::Bool(true);
                    if continued.stderr_fragment_only
                        && output["exit_code"] == 0
                        && output["stderr"] == ""
                    {
                        output["prior_stderr_fragment_only"] = Value::Bool(true);
                    }
                }
                ToolOutcome::Completed {
                    output: output.into(),
                }
            }
            Err(error) => exec_error(error),
        }
    }
}

/// Safe SDK default: every shell command requires exact Host approval.
pub fn guarded_exec_command_descriptor(mut restriction: ToolRestriction) -> ToolDescriptor {
    restriction.bounds.approval = ApprovalPolicy::Required;
    build_exec_command_descriptor(restriction, true)
}

/// Exposes only explicit Host execution with exact approval. Pair with an
/// executor whose `sandboxed_execution_enabled` is false. Suitable for Hosts
/// providing their own isolation; this descriptor does not grant authority.
pub fn approved_host_exec_command_descriptor(mut restriction: ToolRestriction) -> ToolDescriptor {
    restriction.bounds.approval = ApprovalPolicy::Required;
    build_exec_command_descriptor(restriction, false)
}

/// Interactive CLI profile: the workspace permission policy may auto-run an
/// invocation only after its operation planner selected a constrained routine
/// sandbox. Applications must opt in explicitly.
pub fn workspace_exec_command_descriptor(restriction: ToolRestriction) -> ToolDescriptor {
    build_exec_command_descriptor(restriction, true)
}

fn build_exec_command_descriptor(
    mut restriction: ToolRestriction,
    sandboxed_execution_enabled: bool,
) -> ToolDescriptor {
    apply_exec_restriction(&mut restriction);
    let effect_scopes = restricted_exec_effects(&restriction);
    let host_execution_available = effect_scopes.contains(&EffectScope::HostExecution);
    let mut input_schema = json!({
        "type": "object",
        "required": if sandboxed_execution_enabled { vec!["cmd"] } else { vec!["cmd", "sandbox_permissions", "justification"] },
        "properties": {
            "cmd": { "type": "string", "minLength": 1 },
            "workdir": { "type": "string", "minLength": 1 },
            "check_inputs": {"type":"array","items":{"type":"string","minLength":1},"minItems":1,"maxItems":16,
                "description":"Optional test inputs relative to workdir. Include source, fixtures and shared dependencies."},
            "session": {
                "type":"object",
                "description":"Only for background jobs, explicit early return or interaction. Keep cmd unchanged.",
                "required":["kind"],
                "properties":{
                    "kind":{"type":"string","enum":["background","tty","pipe"],"description":"background closes stdin. tty opens a terminal. pipe keeps stdin open for later input."},
                    "label":{"type":"string","minLength":1,"maxLength":80},
                    "return_after_ms":{"type":"integer","minimum":1,"description":"Return a live session after this delay if still running."}
                },
                "additionalProperties":false
            },
            "tty": { "type": "boolean" },
            "stdin_open": { "type": "boolean", "description": "Keep non-TTY stdin open for later input. Default closed." },
            "wait_mode": wait_mode_schema(),
            "yield_time_ms": yield_time_schema(),
            "max_output_tokens": {
                "type": "integer", "minimum": 1,
                "description": "Output budget for this launch, including interactive sessions."
            },
            "sandbox_permissions": {
                "type": "string",
                "enum": if sandboxed_execution_enabled { vec!["use_default", "require_escalated"] } else { vec!["require_escalated"] }
            },
            "justification": { "type": "string", "minLength": 1 }
        },
        "additionalProperties": false
    });
    if sandboxed_execution_enabled && !host_execution_available {
        let properties = input_schema["properties"].as_object_mut().unwrap();
        properties.remove("sandbox_permissions");
        properties.remove("justification");
    }
    ToolDescriptor {
        tool_id: ToolId::new(EXEC_COMMAND_ID),
        model_schema: ModelToolSchema {
            name: "exec_command".to_owned(),
            description: format!(
                "{}{} {}",
                if sandboxed_execution_enabled && !host_execution_available {
                    "Run a shell command in the workspace sandbox."
                } else if sandboxed_execution_enabled {
                    concat!(
                        "Run a shell command. Commands use the workspace sandbox by default. ",
                        "When that sandbox prevents an operation the user requested, retry with ",
                        "sandbox_permissions='require_escalated' and a concise justification; ",
                        "the Host will decide whether to ask the user."
                    )
                } else {
                    concat!(
                        "Run a shell command after exact Host approval. This Host does not offer ",
                        "the workspace sandbox. Set sandbox_permissions='require_escalated' and ",
                        "provide a concise justification on every command."
                    )
                },
                if host_execution_available || !sandboxed_execution_enabled {
                    " Never tell the user to run the command manually merely because escalation is required."
                } else {
                    ""
                },
                concat!(
                    "Foreground waits for exit, 60s of silence or 120s total. Omit session for foreground work. ",
                    "Use write_stdin for a returned session_id. stdout/stderr share a budget, ",
                    "keeping both ends. Avoid output filters that mask failures."
                )
            ),
            input_schema,
        },
        output_schema: exec_output_schema(),
        effect_scopes,
        restriction,
        idempotency: ToolIdempotency::NonIdempotent,
        concurrency: ToolConcurrency::PerRunSerial,
    }
}

/// Safe SDK default: input to a live process requires exact Host approval.
/// Polls use the same static descriptor and therefore inherit this default.
pub fn guarded_write_stdin_descriptor(mut restriction: ToolRestriction) -> ToolDescriptor {
    restriction.bounds.approval = ApprovalPolicy::Required;
    build_write_stdin_descriptor(restriction)
}

/// Interactive CLI profile. Pure polls auto-run. Sending bytes or EOF
/// requires the capabilities of the original session.
pub fn workspace_write_stdin_descriptor(restriction: ToolRestriction) -> ToolDescriptor {
    build_write_stdin_descriptor(restriction)
}

fn build_write_stdin_descriptor(mut restriction: ToolRestriction) -> ToolDescriptor {
    apply_exec_restriction(&mut restriction);
    let effect_scopes = restricted_exec_effects(&restriction);
    ToolDescriptor {
        tool_id: ToolId::new(WRITE_STDIN_ID),
        model_schema: ModelToolSchema {
            name: "write_stdin".to_owned(),
            description: concat!(
                "Poll a live session or send chars to tty/pipe. Returns new output and exit status. ",
                "Input may be undelivered if already exited. Read-only actions: list, result (retained output by session_id), ",
                "wait_any or wait_all (session_ids). Prefer one wait over repeated polls."
            )
            .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "integer", "minimum": 1 },
                    "action": {"type":"string","enum":["list","result","wait_any","wait_all"]},
                    "session_ids":{"type":"array","items":{"type":"integer","minimum":1},"minItems":1,"maxItems":16},
                    "chars": { "type": "string" },
                    "close_stdin": {
                        "type": "boolean",
                        "description": "Pipe only. Send EOF after optional final chars and wait for exit by default."
                    },
                    "wait_mode": wait_mode_schema(),
                    "yield_time_ms": yield_time_schema(),
                    "max_output_tokens": {
                        "type": "integer", "minimum": 1,
                        "description": "Budget for new output or retained results."
                    }
                },
                "additionalProperties": false
            }),
        },
        output_schema: observation::output_schema(),
        effect_scopes,
        restriction,
        idempotency: ToolIdempotency::NonIdempotent,
        concurrency: ToolConcurrency::PerRunSerial,
    }
}

fn apply_exec_restriction(restriction: &mut ToolRestriction) {
    restriction.bounds.sandbox.required = true;
    restriction.bounds.sandbox.allowed_profiles =
        BTreeSet::from([GUARDED_EXEC_SANDBOX_PROFILE.to_owned()]);
    restriction.bounds.process.interactive.enabled = true;
    restriction.bounds.process.interactive.allow_child_processes = true;
    restriction.bounds.environment.inherit_host_environment = false;
}

fn exec_effects() -> BTreeSet<EffectScope> {
    BTreeSet::from([
        EffectScope::Process,
        EffectScope::Network,
        EffectScope::FilesystemRead,
        EffectScope::FilesystemWrite,
        EffectScope::EnvironmentRead,
        EffectScope::ExternalSideEffect,
        EffectScope::HostExecution,
    ])
}

fn restricted_exec_effects(restriction: &ToolRestriction) -> BTreeSet<EffectScope> {
    exec_effects()
        .intersection(&restriction.bounds.allowed_effects)
        .copied()
        .collect()
}

fn requested_host_execution(arguments: &Value) -> Result<bool, ToolOutcome> {
    match arguments
        .get("sandbox_permissions")
        .and_then(Value::as_str)
        .unwrap_or(DEFAULT_SANDBOX_PERMISSION)
    {
        DEFAULT_SANDBOX_PERMISSION => Ok(false),
        REQUIRE_ESCALATED_PERMISSION => Ok(true),
        _ => Err(rejected(
            "exec_sandbox_permissions_invalid",
            "sandbox_permissions must be 'use_default' or 'require_escalated'",
        )),
    }
}

fn escalation_justification(
    arguments: &Value,
    host_execution: bool,
) -> Result<Option<&str>, ToolOutcome> {
    let justification = arguments
        .get("justification")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    if host_execution && justification.is_none() {
        return Err(rejected(
            "exec_escalation_justification_missing",
            "require_escalated needs a concise non-empty justification for Host review",
        ));
    }
    Ok(justification)
}

fn host_execution_capabilities_are_complete(request: &CapabilityRequest) -> bool {
    [
        EffectScope::HostExecution,
        EffectScope::Network,
        EffectScope::FilesystemRead,
        EffectScope::FilesystemWrite,
        EffectScope::ExternalSideEffect,
    ]
    .into_iter()
    .all(|effect| request.requires(effect))
        && [
            EffectScope::Network,
            EffectScope::FilesystemRead,
            EffectScope::FilesystemWrite,
            EffectScope::ExternalSideEffect,
        ]
        .into_iter()
        .all(|effect| {
            request
                .resources_for(effect)
                .any(|selector| matches!(selector, CapabilitySelector::Unrestricted))
        })
}

fn host_execution_summary(arguments: &Value, command: &str, justification: &str) -> String {
    let workdir = arguments
        .get("workdir")
        .and_then(Value::as_str)
        .map(display_payload);
    match workdir {
        Some(workdir) => format!(
            "Execute outside the workspace sandbox (workdir: {workdir}): {}; Reason: {}",
            display_command(command),
            display_payload(justification)
        ),
        None => format!(
            "Execute outside the workspace sandbox: {}; Reason: {}",
            display_command(command),
            display_payload(justification)
        ),
    }
}

fn sandbox_network_access(
    request: &CapabilityRequest,
) -> Result<SandboxNetworkAccess, ToolOutcome> {
    if !request.requires(EffectScope::Network) {
        return Ok(SandboxNetworkAccess::Disabled);
    }
    let mut exact = BTreeSet::new();
    for selector in request.resources_for(EffectScope::Network) {
        match selector {
            CapabilitySelector::Exact(target) => {
                exact.insert(target.clone());
            }
            CapabilitySelector::Unrestricted => return Ok(SandboxNetworkAccess::Unrestricted),
            _ => {
                return Err(rejected(
                    "exec_network_lease_invalid",
                    "network lease cannot be materialized by the process sandbox",
                ))
            }
        }
    }
    if exact.is_empty() {
        Err(rejected(
            "exec_network_lease_missing",
            "network effect has no granted network resource",
        ))
    } else {
        Ok(SandboxNetworkAccess::ExactTargets(exact))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CommandClassification {
    read_only: bool,
    destructive: bool,
    network: bool,
}

/// Conservative lexical classification only affects prompting and display;
/// the mandatory OS sandbox remains the authority boundary. Unknown commands
/// are treated as workspace-mutating, while destructive commands always need
/// explicit review under the interactive workspace policy.
fn classify_command(command: &str) -> CommandClassification {
    let mut destructive = false;
    let mut network = false;
    let mut read_only = false;
    for segment in command_segments(command) {
        let words = shell_words::split(segment)
            .unwrap_or_else(|_| segment.split_whitespace().map(str::to_owned).collect());
        destructive |= segment_is_destructive(&words);
        network |= segment_uses_network(&words);
        // A separator outside quotes always makes this a compound script,
        // even if only one side contains a non-empty command.
        if segment.len() == command.len() && command_is_simple(command) && !destructive && !network
        {
            let normalized = words
                .iter()
                .map(|s| normalize_command_token(s))
                .collect::<Vec<_>>();
            read_only = known_read_only_command(&normalized);
        }
    }
    CommandClassification {
        read_only,
        destructive,
        network,
    }
}

fn normalize_command_token(token: &str) -> String {
    Path::new(token)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(token)
        .to_ascii_lowercase()
}

/// Inspect command boundaries before word splitting removes newlines, quotes
/// and escapes. Never modify the script supplied to the shell or reviewer.
fn command_segments(command: &str) -> impl Iterator<Item = &str> {
    let mut quote = None;
    let mut escaped = false;
    let mut comment = false;
    let mut word_start = true;
    command
        .split(move |c: char| {
            if comment {
                if c != '\n' {
                    return false;
                }
                comment = false;
            } else if escaped {
                escaped = false;
                if c != '\n' {
                    word_start = false;
                }
                return false;
            } else if c == '\\' && quote != Some('\'') {
                escaped = true;
                return false;
            } else if let Some(open) = quote {
                if c == open {
                    quote = None;
                }
                return false;
            } else if matches!(c, '\'' | '"') {
                quote = Some(c);
                word_start = false;
                return false;
            } else if c == '#' && word_start {
                comment = true;
                return false;
            }
            let separator = matches!(c, '\n' | ';' | '|' | '&' | '(' | ')');
            word_start = separator || matches!(c, ' ' | '\t');
            separator
        })
        .filter(|segment| !segment.trim().is_empty())
}

fn strip_command_wrappers(segment: &[String]) -> &[String] {
    let mut index = 0;
    while let Some(token) = segment.get(index) {
        if token.contains('=') && !token.starts_with('-') {
            index += 1;
            continue;
        }
        let verb = normalize_command_token(token);
        if matches!(verb.as_str(), "env" | "command" | "nohup" | "time" | "nice") {
            index += 1;
            while let Some(arg) = segment.get(index) {
                if arg.starts_with('-') || (verb == "env" && arg.contains('=')) {
                    index += 1;
                } else {
                    break;
                }
            }
            continue;
        }
        break;
    }
    &segment[index..]
}

fn inner_shell_script(segment: &[String]) -> Option<&str> {
    let verb = normalize_command_token(segment.first()?);
    if !matches!(verb.as_str(), "sh" | "bash" | "zsh" | "dash" | "ksh") {
        return None;
    }
    let mut iter = segment.iter().skip(1);
    while let Some(arg) = iter.next() {
        if arg == "-c"
            || arg == "-lc"
            || (arg.starts_with('-') && !arg.starts_with("--") && arg.ends_with('c'))
        {
            return iter.next().map(String::as_str);
        }
    }
    None
}

fn segment_is_destructive(segment: &[String]) -> bool {
    let segment = strip_command_wrappers(segment);
    let Some(first) = segment.first() else {
        return false;
    };
    let verb = normalize_command_token(first);
    if verb == "sudo" {
        return true;
    }
    if let Some(script) = inner_shell_script(segment) {
        return classify_command(script).destructive;
    }
    let normalized = segment
        .iter()
        .map(|token| normalize_command_token(token))
        .collect::<Vec<_>>();
    matches!(
        verb.as_str(),
        "rm" | "rmdir"
            | "unlink"
            | "shred"
            | "truncate"
            | "dd"
            | "mkfs"
            | "killall"
            | "pkill"
            | "shutdown"
            | "reboot"
    ) || (verb == "git" && git_is_destructive(&normalized))
        || (verb == "find" && normalized.iter().any(|token| token == "-delete"))
}

fn segment_uses_network(segment: &[String]) -> bool {
    let segment = strip_command_wrappers(segment);
    let Some(first) = segment.first() else {
        return false;
    };
    if let Some(script) = inner_shell_script(segment) {
        return classify_command(script).network;
    }
    let verb = normalize_command_token(first);
    let normalized = segment
        .iter()
        .map(|token| normalize_command_token(token))
        .collect::<Vec<_>>();
    matches!(
        verb.as_str(),
        "curl" | "wget" | "ssh" | "scp" | "sftp" | "nc" | "ncat" | "telnet" | "ftp" | "rsync"
    ) || (verb == "git" && git_uses_network(&normalized))
}

fn command_is_simple(command: &str) -> bool {
    !["\n", "&&", "||", ";", "|", ">", "<", "`", "$("]
        .iter()
        .any(|operator| command.contains(operator))
}

fn known_read_only_command(tokens: &[String]) -> bool {
    let Some(command) = tokens.first().map(String::as_str) else {
        return false;
    };
    match command {
        "cat" | "cut" | "echo" | "head" | "id" | "ls" | "nl" | "pwd" | "stat" | "tail" | "true"
        | "false" | "uname" | "uniq" | "wc" | "which" | "whoami" => true,
        "grep" => !tokens.iter().any(|token| token == "--include-zero"),
        "rg" => !tokens.iter().any(|token| {
            matches!(
                token.as_str(),
                "--pre" | "--hostname-bin" | "--search-zip" | "-z"
            ) || token.starts_with("--pre=")
                || token.starts_with("--hostname-bin=")
        }),
        "find" => !tokens.iter().any(|token| {
            matches!(
                token.as_str(),
                "-delete"
                    | "-exec"
                    | "-execdir"
                    | "-ok"
                    | "-okdir"
                    | "-fls"
                    | "-fprint"
                    | "-fprint0"
                    | "-fprintf"
            )
        }),
        "git" => git_is_read_only(tokens),
        _ => false,
    }
}

fn git_subcommand(tokens: &[String]) -> Option<&str> {
    let git = tokens.iter().position(|token| token == "git")?;
    let mut index = git + 1;
    while let Some(token) = tokens.get(index) {
        match token.as_str() {
            "-C" | "-c" | "--git-dir" | "--work-tree" | "--namespace" => index += 2,
            value if value.starts_with('-') => index += 1,
            value => return Some(value),
        }
    }
    None
}

fn git_is_read_only(tokens: &[String]) -> bool {
    matches!(
        git_subcommand(tokens),
        Some("status" | "log" | "diff" | "show" | "rev-parse" | "ls-files" | "grep")
    ) || matches!(git_subcommand(tokens), Some("branch"))
        && tokens
            .iter()
            .skip_while(|token| token.as_str() != "branch")
            .skip(1)
            .all(|token| {
                matches!(
                    token.as_str(),
                    "--list"
                        | "-l"
                        | "--show-current"
                        | "-a"
                        | "--all"
                        | "-r"
                        | "--remotes"
                        | "-v"
                        | "-vv"
                        | "--verbose"
                ) || token.starts_with("--format=")
            })
}

fn git_is_destructive(tokens: &[String]) -> bool {
    match git_subcommand(tokens) {
        Some("clean") => true,
        Some("reset") => tokens.iter().any(|token| token == "--hard"),
        _ => false,
    }
}

fn git_uses_network(tokens: &[String]) -> bool {
    matches!(
        git_subcommand(tokens),
        Some("clone" | "fetch" | "pull" | "push" | "ls-remote" | "submodule")
    )
}

fn display_command(command: &str) -> String {
    display_payload(command)
}

fn display_payload(payload: &str) -> String {
    const HEAD_CHARS: usize = 120;
    const TAIL_CHARS: usize = 80;

    let normalized = payload
        .chars()
        .flat_map(|character| match character {
            '\n' => "\\n".chars().collect::<Vec<_>>(),
            '\r' => "\\r".chars().collect::<Vec<_>>(),
            '\t' => "\\t".chars().collect::<Vec<_>>(),
            value if value.is_control() => "�".chars().collect::<Vec<_>>(),
            value => vec![value],
        })
        .collect::<Vec<_>>();
    if normalized.len() <= HEAD_CHARS + TAIL_CHARS {
        return normalized.into_iter().collect();
    }
    let omitted = normalized.len() - HEAD_CHARS - TAIL_CHARS;
    let head = normalized.iter().take(HEAD_CHARS).collect::<String>();
    let tail = normalized
        .iter()
        .skip(normalized.len() - TAIL_CHARS)
        .collect::<String>();
    format!("{head} … <{omitted} chars omitted> … {tail}")
}

fn exec_output_schema() -> Value {
    json!({
        "type": "object",
        "required": ["stdout", "stderr", "alive", "wall_time_seconds", "truncated", "dropped_bytes", "sandbox_backend"],
        "properties": {
            "stdout": { "type": "string" },
            "stderr": { "type": "string" },
            "stdout_continued": {
                "type": "boolean",
                "description": "An earlier poll returned stdout or reported a capture gap."
            },
            "stderr_continued": {
                "type": "boolean",
                "description": "An earlier poll returned stderr or reported a capture gap."
            },
            "prior_stderr_fragment_only": {
                "type": "boolean",
                "description": "Prior stderr contained no line break, ASCII digit or capture gap."
            },
            "alive": { "type": "boolean" },
            "exit_code": { "type": "integer" },
            "session_id": { "type": "integer" },
            "wall_time_seconds": { "type": "number" },
            "output_wait_ms": {
                "type": "integer", "minimum": 0,
                "description": "Elapsed milliseconds in this output-mode poll when no exit was observed."
            },
            "truncated": { "type": "boolean" },
            "dropped_bytes": {
                "type": "integer",
                "description": "Bytes omitted by capture limits or by shortening the decoded output."
            },
            "check_snapshot": {"type":"object"},
            "test_summary": {"type":"object"},
            "sandbox_backend": { "type": "string" }
        },
        "additionalProperties": false
    })
}

fn validate_workdir_argument(value: Option<&Value>) -> Result<(), ToolOutcome> {
    match value {
        Some(Value::String(path)) if path.contains('\0') => Err(rejected(
            "exec_workdir_invalid",
            "workdir cannot contain a NUL byte",
        )),
        Some(Value::String(path)) if !path.trim().is_empty() => Ok(()),
        Some(_) => Err(rejected(
            "exec_workdir_invalid",
            "workdir must be a non-empty string",
        )),
        None => Ok(()),
    }
}

#[derive(Debug)]
enum WorkdirResolutionError {
    Invalid(String),
    Outside(PathBuf),
}

impl WorkdirResolutionError {
    fn into_message(self) -> String {
        match self {
            Self::Invalid(message) => message,
            Self::Outside(cwd) => format!(
                "workdir is outside the Host-approved workspace: {}",
                cwd.display()
            ),
        }
    }
}

fn resolve_workdir(
    value: Option<&Value>,
    primary: Option<&Path>,
    writable_roots: &[PathBuf],
) -> Result<PathBuf, WorkdirResolutionError> {
    let cwd = resolve_command_directory(value, primary, writable_roots)
        .map_err(WorkdirResolutionError::Invalid)?;
    if !writable_roots.iter().any(|root| cwd.starts_with(root)) {
        return Err(WorkdirResolutionError::Outside(cwd));
    }
    Ok(cwd)
}

fn default_command_directory<'a>(
    primary: Option<&'a Path>,
    writable_roots: &'a [PathBuf],
) -> Result<&'a Path, &'static str> {
    // Policy roots describe authority, not preference. Never change the
    // implicit target when a grant is narrowed or a root is added.
    match (primary, writable_roots) {
        (Some(path), roots) if roots.iter().any(|root| root == path) => Ok(path),
        (Some(_), _) => Err("primary workspace is unavailable under the current policy"),
        (None, [only]) => Ok(only.as_path()),
        (None, []) => Err("no workspace root is available"),
        (None, _) => Err("multiple workspace roots without a primary: specify an absolute workdir"),
    }
}

fn workdir_hint(primary: Option<&Path>, writable_roots: &[PathBuf]) -> &'static str {
    if default_command_directory(primary, writable_roots).is_ok() {
        " Omit workdir only for the default workspace. Relative paths start there on each call. For another workspace use its exact path."
    } else {
        " Specify an absolute workdir in a permitted workspace."
    }
}

fn resolve_command_directory(
    value: Option<&Value>,
    primary: Option<&Path>,
    writable_roots: &[PathBuf],
) -> Result<PathBuf, String> {
    let base = || default_command_directory(primary, writable_roots);
    let requested = match value {
        Some(Value::String(path)) if !path.trim().is_empty() => {
            let path = Path::new(path);
            if path.is_absolute() {
                path.to_path_buf()
            } else {
                base()?.join(path)
            }
        }
        Some(_) => return Err("workdir must be a non-empty string".to_owned()),
        None => base()?.to_owned(),
    };
    let hint = if value.is_some() {
        workdir_hint(primary, writable_roots)
    } else {
        ""
    };
    let cwd = std::fs::canonicalize(&requested)
        .map_err(|error| format!("resolve workdir '{}': {error}.{hint}", requested.display()))?;
    if !cwd.is_dir() {
        return Err(format!(
            "workdir is not a directory: {}.{hint}",
            cwd.display()
        ));
    }
    Ok(cwd)
}

fn shell_supports_pipefail(shell: &Path) -> bool {
    matches!(
        shell.file_stem().and_then(|name| name.to_str()),
        Some("bash" | "zsh")
    )
}

fn pipeline_uses_pipefail(shell: &Path, policy: ShellPipelineExitStatus) -> bool {
    match policy {
        ShellPipelineExitStatus::Auto => shell_supports_pipefail(shell),
        ShellPipelineExitStatus::Pipefail => true,
        ShellPipelineExitStatus::Native => false,
    }
}

fn posix_shell_arguments(shell: &Path, cmd: &str, policy: ShellPipelineExitStatus) -> Vec<String> {
    // Initialize after shell startup files, without enabling errexit or parsing
    // the user's command. Explicit recovery and subsequent commands retain their
    // normal shell semantics. Unsupported shells receive the command unchanged.
    let command = if pipeline_uses_pipefail(shell, policy) {
        format!("set -o pipefail\n{cmd}")
    } else {
        cmd.to_owned()
    };
    vec!["-c".to_owned(), command]
}

#[cfg(unix)]
fn shell_arguments(shell: &Path, cmd: &str, policy: ShellPipelineExitStatus) -> Vec<String> {
    posix_shell_arguments(shell, cmd, policy)
}

#[cfg(windows)]
fn shell_arguments(shell: &Path, cmd: &str, policy: ShellPipelineExitStatus) -> Vec<String> {
    match shell
        .file_stem()
        .and_then(|name| name.to_str())
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "powershell" | "pwsh" => vec![
            "-NoLogo".to_owned(),
            "-NoProfile".to_owned(),
            "-Command".to_owned(),
            format!("[Console]::OutputEncoding = [System.Text.Encoding]::UTF8; {cmd}"),
        ],
        "cmd" => vec![
            "/D".to_owned(),
            "/S".to_owned(),
            "/C".to_owned(),
            cmd.to_owned(),
        ],
        _ => posix_shell_arguments(shell, cmd, policy),
    }
}

fn yield_time_schema() -> Value {
    json!({
        "type": "integer",
        "minimum": 1,
        "description": "Optional early return. Does not stop the process."
    })
}

const DIRECT_LAUNCH_CONTROLS: &[&str] = &["tty", "stdin_open", "wait_mode", "yield_time_ms"];

/// The planner, executor and recovery guard must agree about input authority.
pub(crate) struct CommandLaunch {
    pub(crate) tty: bool,
    pub(crate) stdin_open: bool,
    mode: ExecWaitMode,
    session_wait_ms: Option<u64>,
}

struct LaunchWait {
    duration: Duration,
    idle_limit: Option<Duration>,
}

impl CommandLaunch {
    pub(crate) fn parse(args: &Value) -> Result<Self, ToolOutcome> {
        let Some(session) = args.get("session") else {
            let tty = args["tty"] == true;
            let stdin_open = args["stdin_open"] == true;
            return Ok(Self {
                tty,
                stdin_open,
                mode: wait_mode(args, tty, stdin_open)?,
                session_wait_ms: None,
            });
        };
        if DIRECT_LAUNCH_CONTROLS
            .iter()
            .any(|key| args.get(key).is_some())
        {
            return Err(rejected(
                "exec_session_conflict",
                "Use session alone for background or interactive work",
            ));
        }
        let (tty, stdin_open) = match session["kind"].as_str() {
            Some("background") => (false, false),
            Some("tty") => (true, false),
            Some("pipe") => (false, true),
            _ => {
                return Err(rejected(
                    "exec_session_invalid",
                    "Select background, tty or pipe",
                ))
            }
        };
        let ms = match session.get("return_after_ms") {
            Some(v) => v.as_u64().filter(|ms| *ms > 0).ok_or_else(|| {
                rejected(
                    "exec_session_invalid",
                    "return_after_ms must be a positive integer",
                )
            })?,
            None if tty || stdin_open => 10_000,
            None => 1_000,
        };
        Ok(Self {
            tty,
            stdin_open,
            mode: ExecWaitMode::for_interaction(tty, stdin_open),
            session_wait_ms: Some(ms),
        })
    }

    pub(crate) fn implicit_foreground(&self, args: &Value) -> bool {
        // Only the implicit foreground wait can grow with output. Sessions and
        // explicit SDK controls retain their original observation windows.
        self.session_wait_ms.is_none()
            && !self.tty
            && !self.stdin_open
            && self.mode == ExecWaitMode::Completion
            && args.get("wait_mode").is_none()
            && args.get("yield_time_ms").is_none()
    }

    fn wait(&self, args: &Value, maximum_ms: Option<u64>) -> LaunchWait {
        let foreground = self.implicit_foreground(args);
        let duration = match self.session_wait_ms {
            Some(ms) => Duration::from_millis(ms.min(maximum_ms.unwrap_or(ms))),
            None if foreground => bounded_wait(args, maximum_ms, 120_000),
            None => command_wait(args, maximum_ms, self.mode),
        };
        LaunchWait {
            duration,
            idle_limit: foreground.then_some(Duration::from_secs(60)),
        }
    }
}

fn wait_mode_schema() -> Value {
    json!({
        "type": "string",
        "enum": ["output", "completion"],
        "description": "completion waits for exit (default for non-TTY polls). output waits for a pause (default for TTY or input)."
    })
}

fn wait_mode(arguments: &Value, tty: bool, has_input: bool) -> Result<ExecWaitMode, ToolOutcome> {
    match arguments.get("wait_mode") {
        None => Ok(ExecWaitMode::for_interaction(tty, has_input)),
        Some(Value::String(value)) if value == "output" => Ok(ExecWaitMode::Output),
        Some(Value::String(value)) if value == "completion" => Ok(ExecWaitMode::Completion),
        Some(_) => Err(rejected(
            "exec_wait_mode_invalid",
            "wait_mode must be 'output' or 'completion'",
        )),
    }
}

fn command_wait(arguments: &Value, maximum_ms: Option<u64>, mode: ExecWaitMode) -> Duration {
    bounded_wait(
        arguments,
        maximum_ms,
        match mode {
            ExecWaitMode::Completion => 60_000,
            ExecWaitMode::Output => 10_000,
        },
    )
}

fn poll_wait(arguments: &Value, maximum_ms: Option<u64>, mode: ExecWaitMode) -> Duration {
    match mode {
        ExecWaitMode::Completion => command_wait(arguments, maximum_ms, mode),
        ExecWaitMode::Output => bounded_wait(arguments, maximum_ms, 5_000),
    }
}

fn bounded_wait(arguments: &Value, maximum_ms: Option<u64>, default_ms: u64) -> Duration {
    let requested = arguments
        .get("yield_time_ms")
        .and_then(Value::as_u64)
        .unwrap_or(default_ms)
        .max(1);
    Duration::from_millis(requested.min(maximum_ms.unwrap_or(requested)))
}

fn observation_window(requested: Duration, deadline: Option<tokio::time::Instant>) -> Duration {
    // Reserve a short interval for draining and returning the observation.
    // Otherwise a wait equal to the Host bound races the outer tool timeout
    // and misclassifies a still-running session as an unknown effect.
    let remaining = deadline.map(|deadline| {
        deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .saturating_sub(Duration::from_millis(50))
            .max(Duration::from_millis(1))
    });
    remaining.map_or(requested, |remaining| requested.min(remaining))
}

fn output_byte_limit(arguments: &Value, maximum_bytes: Option<u64>) -> usize {
    let requested = arguments
        .get("max_output_tokens")
        .and_then(Value::as_u64)
        .map(|tokens| tokens.saturating_mul(4));
    let bytes = match (requested, maximum_bytes) {
        (Some(requested), Some(maximum)) => requested.min(maximum),
        (Some(requested), None) => requested,
        (None, Some(maximum)) => maximum,
        (None, None) => 64 * 1024,
    };
    usize::try_from(bytes.max(1)).unwrap_or(usize::MAX)
}

pub(super) fn bounded_streams(
    stdout: &str,
    stderr: &str,
    max_output_bytes: usize,
) -> (String, String, u64) {
    // Reserve space for both streams. A short or absent stream gives its unused
    // share to the other; verbose stdout must not hide stderr diagnostics.
    let stdout_budget = stdout.len().min(max_output_bytes / 2);
    let stderr_budget = stderr.len().min(max_output_bytes - stdout_budget);
    let stdout_budget = stdout.len().min(max_output_bytes - stderr_budget);
    let (stdout, stdout_omitted) = shorten_exec_output(stdout, stdout_budget);
    let (stderr, stderr_omitted) = shorten_exec_output(stderr, stderr_budget);
    (
        stdout,
        stderr,
        stdout_omitted.saturating_add(stderr_omitted),
    )
}

fn render_result(
    result: ExecPollResult,
    session_id: ExecSessionId,
    max_output_bytes: usize,
    sandbox_backend: &str,
    output_wait: Option<Duration>,
) -> Value {
    let (stdout, stderr, omitted) =
        bounded_streams(&result.stdout, &result.stderr, max_output_bytes);
    let dropped_bytes = result.dropped_bytes.saturating_add(omitted);
    let mut value = Map::from_iter([
        ("stdout".to_owned(), json!(stdout)),
        ("stderr".to_owned(), json!(stderr)),
        ("alive".to_owned(), json!(result.alive)),
        (
            "wall_time_seconds".to_owned(),
            json!(result.wall_time_seconds),
        ),
        ("truncated".to_owned(), json!(dropped_bytes > 0)),
        ("dropped_bytes".to_owned(), json!(dropped_bytes)),
        ("sandbox_backend".to_owned(), json!(sandbox_backend)),
    ]);
    if result.alive {
        value.insert("session_id".to_owned(), json!(session_id.get()));
        if let Some(wait) = output_wait {
            value.insert("output_wait_ms".to_owned(), json!(wait.as_millis()));
        }
    }
    if let Some(exit_code) = result.exit_code {
        value.insert("exit_code".to_owned(), json!(exit_code));
    }
    Value::Object(value)
}

fn shorten_exec_output(text: &str, max_bytes: usize) -> (String, u64) {
    if text.len() <= max_bytes {
        return (text.to_owned(), 0);
    }
    const OMITTED: &str = "\n[... omitted ...]\n";
    // Tiny budgets cannot fit both framing and useful text. Return a suffix;
    // the enclosing result still carries the truncation flag and omitted count.
    let (head_budget, tail_budget) = if max_bytes > OMITTED.len() + 1 {
        let content_budget = max_bytes - OMITTED.len();
        (content_budget / 2, content_budget - content_budget / 2)
    } else {
        (0, max_bytes)
    };
    let mut head_end = head_budget;
    while !text.is_char_boundary(head_end) {
        head_end -= 1;
    }
    let mut tail_start = text.len() - tail_budget;
    while !text.is_char_boundary(tail_start) {
        tail_start += 1;
    }
    let head = &text[..head_end];
    let tail = &text[tail_start..];
    let omitted = text.len() - head.len() - tail.len();
    let output = if head_budget > 0 {
        format!("{head}{OMITTED}{tail}")
    } else {
        tail.to_owned()
    };
    (output, omitted as u64)
}

fn rejected(code: impl Into<String>, message: impl Into<String>) -> ToolOutcome {
    ToolOutcome::Rejected {
        code: code.into(),
        message: message.into(),
    }
}

fn failed(code: impl Into<String>, message: impl Into<String>, retryable: bool) -> ToolOutcome {
    ToolOutcome::Failed {
        code: code.into(),
        message: message.into(),
        retryable,
    }
}

fn exec_error(error: ExecProcessError) -> ToolOutcome {
    match error {
        ExecProcessError::Cancelled => ToolOutcome::Cancelled,
        ExecProcessError::NotFound(_) => rejected("exec_session_not_found", error.to_string()),
        ExecProcessError::Invalid(_) => rejected("exec_invalid", error.to_string()),
        ExecProcessError::Unavailable | ExecProcessError::Io(_) => {
            failed("exec_process_failed", error.to_string(), true)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        approved_host_exec_command_descriptor, classify_command, display_payload, exec_effects,
        guarded_exec_command_descriptor, guarded_write_stdin_descriptor, render_result,
        workspace_exec_command_descriptor, workspace_write_stdin_descriptor, ExecPollResult,
        ExecSessionId,
    };
    use orchestral_core::tool_protocol::{ApprovalPolicy, ToolPolicyBounds, ToolRestriction};
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn paged_capture_respects_host_and_store_bounds_and_legacy_fallbacks() {
        use orchestral_core::agent_protocol::wire::RunId;
        use orchestral_core::tool_protocol::{ToolCallId, ToolId, ToolInvocation};
        let paged = super::ProcessOutputBudget {
            archive_capacity: 8192,
        };
        let legacy = super::ProcessOutputBudget::default();
        let mut call = ToolInvocation {
            run_id: RunId::new("run"),
            call_id: ToolCallId::new("command"),
            tool_id: ToolId::new("exec_command"),
            arguments: json!({}),
        };
        assert_eq!(paged.capture(&call, None), 65536);
        for tokens in [1, 255] {
            call.arguments["max_output_tokens"] = json!(tokens);
            assert!(paged.inline_limit(&call).is_none());
            assert_eq!(paged.preview_limit(&call), Some(tokens * 4));
            assert_eq!(paged.capture(&call, Some(16384)), 8192);
            assert_eq!(paged.capture(&call, Some(512)), 512);
            assert_eq!(legacy.capture(&call, None), tokens * 4);
            assert!(legacy.preview_limit(&call).is_none());
        }
        for tokens in [2048, u64::MAX] {
            call.arguments["max_output_tokens"] = json!(tokens);
            assert!(paged.inline_limit(&call).is_none());
            assert_eq!(
                paged.capture(&call, Some(16384)),
                legacy.capture(&call, Some(16384))
            );
        }
        call.arguments["max_output_tokens"] = json!(256);
        assert_eq!(paged.inline_limit(&call).unwrap().get(), 1024);
        assert!(paged.preview_limit(&call).is_none());
        assert_eq!(paged.capture(&call, Some(512)), 512);
        assert_eq!(paged.capture(&call, Some(16384)), 8192);
        assert_eq!(paged.capture(&call, None), 8192);
        assert!(legacy.inline_limit(&call).is_none());
        assert_eq!(legacy.capture(&call, Some(16384)), 1024);
    }

    #[test]
    fn command_directory_does_not_retarget_when_the_primary_is_removed() {
        use super::{resolve_command_directory, resolve_workdir, WorkdirResolutionError};

        let primary = std::env::current_dir().unwrap().canonicalize().unwrap();
        let other = primary.parent().unwrap().to_owned();
        let roots = [other.clone(), primary.clone()];
        for (base, allowed) in [(None, &roots[..]), (Some(primary.as_path()), &roots[..1])] {
            let hint = super::workdir_hint(base, allowed);
            assert!(!hint.contains("Omit workdir"));
            assert!(hint.contains("absolute workdir"));
        }
        for value in [None, Some(&json!("."))] {
            assert_eq!(
                resolve_command_directory(value, Some(&primary), &roots).unwrap(),
                primary
            );
            assert!(resolve_command_directory(value, None, &roots).is_err());
            assert!(matches!(
                resolve_workdir(value, Some(&primary), &roots[..1]),
                Err(WorkdirResolutionError::Invalid(_))
            ));
            assert_eq!(resolve_workdir(value, None, &roots[1..]).unwrap(), primary);
        }
        let explicit = json!(other);
        assert_eq!(
            resolve_workdir(Some(&explicit), None, &roots).unwrap(),
            other
        );
        assert!(matches!(
            resolve_workdir(Some(&explicit), Some(&primary), &roots[1..]),
            Err(WorkdirResolutionError::Outside(path)) if path == other
        ));
    }

    #[test]
    fn sandbox_cache_default_respects_host_execution_and_explicit_configuration() {
        let temp = std::path::Path::new("run-temp");
        let mut env = std::collections::BTreeMap::new();
        super::default_python_cache(&mut env, temp, true);
        assert!(env.is_empty());
        super::default_python_cache(&mut env, temp, false);
        assert_eq!(env["PYTHONDONTWRITEBYTECODE"], "1");
        let cache = std::path::Path::new(&env["PYTHONPYCACHEPREFIX"]);
        assert_eq!(cache.parent(), Some(temp));
        assert!(!cache.exists());
        let mut next = std::collections::BTreeMap::new();
        super::default_python_cache(&mut next, temp, false);
        assert_ne!(env["PYTHONPYCACHEPREFIX"], next["PYTHONPYCACHEPREFIX"]);
        for value in ["configured", ""] {
            env.clear();
            env.insert("PYTHONPYCACHEPREFIX".to_owned(), value.to_owned());
            super::default_python_cache(&mut env, temp, false);
            assert_eq!(env["PYTHONPYCACHEPREFIX"], value);
            assert_eq!(env.len(), 1);
            env.clear();
            env.insert("PYTHONDONTWRITEBYTECODE".to_owned(), value.to_owned());
            super::default_python_cache(&mut env, temp, false);
            assert_eq!(env["PYTHONDONTWRITEBYTECODE"], value);
            assert!(env.contains_key("PYTHONPYCACHEPREFIX"));
        }
    }

    #[cfg(unix)]
    #[test]
    fn pipeline_status_preserves_upstream_failures_and_explicit_recovery() {
        use super::{shell_arguments, ShellPipelineExitStatus};
        use std::path::Path;

        // Bash is the portable fixture; also exercise Zsh when installed.
        let shells = [Path::new("/bin/bash"), Path::new("/bin/zsh")];
        assert!(
            shells[0].is_file(),
            "Bash is required for this shell fixture"
        );
        for shell in shells.into_iter().filter(|shell| shell.is_file()) {
            for (cmd, expected) in [
                ("(printf 'kept\\n'; exit 17) | cat", 17),
                ("(exit 17) | (exit 23) | cat", 23),
                ("printf 'kept\\n' | cat", 0),
                ("(exit 17) | cat || printf recovered", 0),
                ("(exit 17) | cat; printf continued", 0),
            ] {
                for policy in [
                    ShellPipelineExitStatus::Auto,
                    ShellPipelineExitStatus::Pipefail,
                ] {
                    let output = std::process::Command::new(shell)
                        .args(shell_arguments(shell, cmd, policy))
                        .env_clear()
                        .env("PATH", "/usr/bin:/bin")
                        .output()
                        .unwrap();
                    assert_eq!(
                        output.status.code(),
                        Some(expected),
                        "{shell:?} {cmd}: {output:?}"
                    );
                }
            }
            let output = std::process::Command::new(shell)
                .args(shell_arguments(
                    shell,
                    "(printf 'kept\\n'; exit 17) | cat",
                    ShellPipelineExitStatus::Native,
                ))
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .output()
                .unwrap();
            assert_eq!(output.status.code(), Some(0), "{shell:?}: {output:?}");
            assert_eq!(output.stdout, b"kept\n");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn pipeline_policy_is_part_of_planning_identity_and_rejects_unsupported_shells() {
        use super::{
            CommandEnvironmentSnapshot, GuardedExecCommandExecutor, ShellPipelineExitStatus,
        };
        use crate::{GuardedToolExecutor, ProcessSupervisor};
        use std::sync::Arc;

        let executor = GuardedExecCommandExecutor::new(
            Arc::new(ProcessSupervisor::new(1024).unwrap()),
            "/bin/bash",
            [],
            [],
            CommandEnvironmentSnapshot::default(),
        )
        .unwrap();
        assert!(executor.enables_pipefail());
        let original_contract = executor.planning_contract();
        assert_eq!(original_contract["pipeline_exit_status"], "auto");
        let native = executor
            .clone()
            .with_pipeline_exit_status(ShellPipelineExitStatus::Native)
            .unwrap();
        assert!(!native.enables_pipefail());
        assert_ne!(native.planning_contract(), original_contract);

        // An arbitrary Host executable must not be probed or executed at composition.
        let unsupported = GuardedExecCommandExecutor::new(
            Arc::new(ProcessSupervisor::new(1024).unwrap()),
            std::env::current_exe().unwrap(),
            [],
            [],
            CommandEnvironmentSnapshot::default(),
        )
        .unwrap();
        assert!(!unsupported.enables_pipefail());
        assert!(unsupported
            .with_pipeline_exit_status(ShellPipelineExitStatus::Pipefail)
            .is_err());
    }

    #[test]
    fn auto_preserves_other_shells_without_injecting_unsupported_options() {
        use super::{posix_shell_arguments, ShellPipelineExitStatus};
        use std::path::Path;

        for shell in ["/bin/sh", "/bin/dash", "/usr/bin/fish"] {
            let command = "printf ready | cat";
            assert_eq!(
                posix_shell_arguments(Path::new(shell), command, ShellPipelineExitStatus::Auto),
                vec!["-c", command],
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn auto_preserves_powershell_and_cmd_invocation() {
        use super::{shell_arguments, ShellPipelineExitStatus};
        use std::path::Path;

        for shell in ["powershell.exe", "pwsh.exe", "cmd.exe"] {
            assert_eq!(
                shell_arguments(
                    Path::new(shell),
                    "echo ready",
                    ShellPipelineExitStatus::Auto
                ),
                shell_arguments(
                    Path::new(shell),
                    "echo ready",
                    ShellPipelineExitStatus::Native
                ),
            );
        }
    }

    #[test]
    fn launch_sessions_require_explicit_intent_and_preserve_wait_limits() {
        use super::{CommandLaunch, ExecWaitMode};
        for (args, tty, pipe, ms) in [
            (json!({"cmd":"echo"}), false, false, 120_000),
            (
                json!({"session":{"kind":"background"}}),
                false,
                false,
                1_000,
            ),
            (
                json!({"session":{"kind":"background","return_after_ms":235}}),
                false,
                false,
                235,
            ),
            (json!({"session":{"kind":"tty"}}), true, false, 10_000),
            (
                json!({"session":{"kind":"pipe","return_after_ms":450}}),
                false,
                true,
                450,
            ),
        ] {
            let launch = CommandLaunch::parse(&args).unwrap();
            assert_eq!((launch.tty, launch.stdin_open), (tty, pipe));
            assert_eq!(launch.mode, ExecWaitMode::for_interaction(tty, pipe));
            assert_eq!(launch.wait(&args, None).duration.as_millis(), ms);
            assert_eq!(launch.wait(&args, Some(123)).duration.as_millis(), 123);
        }
        for args in [
            json!({"session":{"kind":"pipe"},"tty":true}),
            json!({"session":{"kind":"background"},"stdin_open":true}),
            json!({"session":{"kind":"tty"},"wait_mode":"completion"}),
            json!({"session":{"kind":"pipe"},"yield_time_ms":50}),
            json!({"session":{"kind":"background","return_after_ms":0}}),
            json!({"session":{"kind":"unknown"}}),
            json!({"session":{}}),
        ] {
            assert!(CommandLaunch::parse(&args).is_err(), "{args}");
        }
    }

    #[test]
    fn process_schemas_distinguish_launch_output_from_follow_up_and_wait_mode() {
        let restriction = ToolRestriction {
            bounds: ToolPolicyBounds::default(),
        };
        let launch = workspace_exec_command_descriptor(restriction.clone()).model_schema;
        let follow = workspace_write_stdin_descriptor(restriction).model_schema;
        for (schema, phase) in [(&launch, "launch"), (&follow, "new output")] {
            let budget = &schema.input_schema["properties"]["max_output_tokens"];
            assert!(
                budget["description"]
                    .as_str()
                    .is_some_and(|s| s.contains(phase)),
                "{budget}"
            );
        }
        // With TTY or input, omitting the duration alone selects an output
        // pause, not completion. Only the mode selects what to wait for.
        assert!(!follow
            .description
            .contains("Omit yield_time_ms to wait for exit"));
        let modes = follow.input_schema["properties"]["wait_mode"]["description"]
            .as_str()
            .unwrap();
        assert!(modes.contains("completion") && modes.contains("output"));
        for tty in [false, true] {
            for input in [false, true] {
                let wait =
                    super::wait_mode(&json!({"wait_mode":"completion"}), tty, input).unwrap();
                assert_eq!(super::poll_wait(&json!({}), None, wait).as_secs(), 60);
            }
        }
    }

    #[test]
    fn command_wait_keeps_explicit_windows_and_interactions_within_host_limits() {
        use super::{command_wait, poll_wait, wait_mode, ExecWaitMode};
        use std::time::Duration;

        for (arguments, tty, has_input, expected_seconds) in [
            (json!({}), false, false, 60),
            (json!({}), true, false, 10),
            (json!({}), false, true, 10),
            (json!({"wait_mode":"output"}), false, false, 10),
            (json!({"wait_mode":"completion"}), true, false, 60),
        ] {
            let mode = wait_mode(&arguments, tty, has_input).unwrap();
            assert_eq!(
                command_wait(&arguments, None, mode),
                Duration::from_secs(expected_seconds)
            );
            assert_eq!(
                poll_wait(&arguments, None, mode),
                Duration::from_secs(if mode == ExecWaitMode::Output { 5 } else { 60 })
            );
        }
        for (explicit, host_ms, expected_ms) in [
            (None, Some(130_000), 60_000),
            (None, Some(8_000), 8_000),
            (Some(1_234), Some(130_000), 1_234),
            (Some(90_000), Some(130_000), 90_000),
            (Some(90_000), Some(20_000), 20_000),
        ] {
            let arguments =
                explicit.map_or_else(|| json!({}), |value| json!({"yield_time_ms":value}));
            assert_eq!(
                command_wait(&arguments, host_ms, ExecWaitMode::Completion),
                Duration::from_millis(expected_ms)
            );
            assert_eq!(
                poll_wait(&arguments, host_ms, ExecWaitMode::Completion),
                Duration::from_millis(expected_ms)
            );
        }
    }

    #[test]
    fn only_implicit_foreground_waits_extend_with_output() {
        use super::CommandLaunch;
        use std::time::Duration;

        for (args, total_ms, adaptive) in [
            (json!({"cmd":"run"}), 120_000, true),
            (json!({"wait_mode":"completion"}), 60_000, false),
            (json!({"wait_mode":"output"}), 10_000, false),
            (json!({"yield_time_ms":250}), 250, false),
            (json!({"tty":true}), 10_000, false),
            (json!({"stdin_open":true}), 10_000, false),
            (json!({"session":{"kind":"background"}}), 1_000, false),
            (json!({"session":{"kind":"pipe"}}), 10_000, false),
        ] {
            let launch = CommandLaunch::parse(&args).unwrap();
            for host_ms in [30_000, 90_000, 130_000] {
                let wait = launch.wait(&args, Some(host_ms));
                assert_eq!(wait.duration, Duration::from_millis(total_ms.min(host_ms)));
                assert_eq!(wait.idle_limit, adaptive.then_some(Duration::from_secs(60)));
            }
        }
    }

    #[test]
    fn command_observation_respects_the_remaining_dispatch_deadline() {
        use super::observation_window;
        use std::time::Duration;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
        let remaining = observation_window(Duration::from_secs(60), Some(deadline));
        assert!(remaining <= Duration::from_millis(11_950));
        assert!(remaining > Duration::from_secs(10));
        assert_eq!(
            observation_window(Duration::from_millis(1_234), Some(deadline)),
            Duration::from_millis(1_234)
        );
        assert_eq!(
            observation_window(Duration::from_secs(60), None),
            Duration::from_secs(60)
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn closing_a_pipe_preserves_input_authority_and_rejects_tty_before_sending() {
        use super::{ExecSpawnSpec, GuardedWriteStdinExecutor, ProcessSupervisor};
        use crate::tool_runtime::GuardedToolExecutor;
        use orchestral_core::agent_protocol::wire::RunId;
        use orchestral_core::tool_protocol::{
            CapabilityRequest, EffectScope, EffectiveToolPolicy, HostToolPolicy, RunToolGrant,
            ToolCallId, ToolId, ToolInvocation, ToolOperationPlan, ToolOperationRisk,
        };
        use tokio_util::sync::CancellationToken;

        let manager = std::sync::Arc::new(ProcessSupervisor::new(1024).unwrap());
        let executor = GuardedWriteStdinExecutor::new(manager.clone());
        let bounds = ToolPolicyBounds {
            allowed_effects: exec_effects(),
            ..Default::default()
        };
        let descriptor = workspace_write_stdin_descriptor(ToolRestriction {
            bounds: bounds.clone(),
        });
        let policy = EffectiveToolPolicy::resolve(
            &HostToolPolicy {
                bounds: bounds.clone(),
            },
            &RunToolGrant { bounds },
            &descriptor.restriction,
        )
        .unwrap();
        let origin = ToolOperationPlan {
            required_capabilities: CapabilityRequest::from_effects(
                [EffectScope::Process, EffectScope::FilesystemWrite]
                    .into_iter()
                    .collect(),
            ),
            risk: ToolOperationRisk::Elevated,
            session_approval_scope: None,
            summary: "accept input".to_owned(),
        };
        let run = RunId::new("input-end");
        for tty in [false, true] {
            let id = manager
                .spawn(ExecSpawnSpec {
                    run_id: run.clone(),
                    program: "/bin/sh".to_owned(),
                    args: vec![
                        "-c".into(),
                        "read line && printf 'actual:%s' \"$line\"".into(),
                    ],
                    cwd: std::fs::canonicalize(".").unwrap(),
                    environment: Default::default(),
                    tty,
                    backend_starts_new_session: false,
                    operation: origin.clone(),
                })
                .await
                .unwrap();
            let plan = |mut arguments: serde_json::Value| {
                arguments["session_id"] = json!(id.get());
                let call = ToolInvocation {
                    run_id: run.clone(),
                    call_id: ToolCallId::new("input"),
                    tool_id: ToolId::new(super::WRITE_STDIN_ID),
                    arguments,
                };
                executor.plan_operation(&call, &descriptor, &policy)
            };
            let poll = plan(json!({"chars":"","close_stdin":false})).unwrap();
            assert_eq!(poll.risk, ToolOperationRisk::Routine);
            assert!(!poll
                .required_capabilities
                .requires(EffectScope::FilesystemWrite));
            assert!(plan(json!({"close_stdin":"true"})).is_err());
            for chars in ["", "payload\n"] {
                let action = plan(json!({"chars":chars,"close_stdin":true}));
                if tty {
                    assert!(action.is_err());
                } else {
                    let operation = action.unwrap();
                    assert_eq!(
                        operation.required_capabilities,
                        origin.required_capabilities
                    );
                    assert_eq!(operation.risk, origin.risk);
                    assert!(operation.summary.to_lowercase().contains("close stdin"));
                }
            }
            // Terminal echo can arrive before the shell's own response.
            let result = manager
                .write_and_poll_with_options(
                    &run,
                    id,
                    Some("ok\n"),
                    super::ExecWaitOptions {
                        mode: super::ExecWaitMode::Completion,
                        duration: Duration::from_secs(3),
                        yield_requested: CancellationToken::new(),
                    },
                    &CancellationToken::new(),
                )
                .await
                .unwrap();
            assert_eq!(result.exit_code, Some(0));
            assert!(result.stdout.contains("actual:ok"));
        }
        manager.close_run(&run).await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn command_completion_observes_exit_after_the_previous_default_window() {
        use super::{command_wait, wait_mode, ExecWaitOptions};
        use crate::exec_process::{ExecSpawnSpec, ProcessSupervisor};
        use orchestral_core::agent_protocol::wire::RunId;
        use orchestral_core::tool_protocol::{
            CapabilityRequest, EffectScope, ToolOperationPlan, ToolOperationRisk,
        };
        use std::collections::BTreeSet;
        use tokio_util::sync::CancellationToken;

        let manager = ProcessSupervisor::new(1024).unwrap();
        let run_id = RunId::new("completion-window");
        let session = manager
            .spawn(ExecSpawnSpec {
                run_id: run_id.clone(),
                program: "/bin/sh".to_owned(),
                args: vec![
                    "-c".to_owned(),
                    "/bin/sleep 12; printf completed; exit 7".to_owned(),
                ],
                cwd: std::fs::canonicalize(".").unwrap(),
                environment: Default::default(),
                tty: false,
                backend_starts_new_session: false,
                operation: ToolOperationPlan {
                    required_capabilities: CapabilityRequest::from_effects(BTreeSet::from([
                        EffectScope::Process,
                    ])),
                    risk: ToolOperationRisk::Routine,
                    session_approval_scope: None,
                    summary: "Observe delayed process completion".to_owned(),
                },
            })
            .await
            .unwrap();
        let arguments = json!({});
        let mode = wait_mode(&arguments, false, false).unwrap();
        let result = manager
            .write_and_poll_with_options(
                &run_id,
                session,
                None,
                ExecWaitOptions {
                    duration: command_wait(&arguments, Some(20_000), mode),
                    mode,
                    yield_requested: CancellationToken::new(),
                },
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        manager.close_run(&run_id).await.unwrap();
        assert!(!result.alive);
        assert_eq!(result.exit_code, Some(7));
        assert_eq!(result.stdout, "completed");
    }

    #[test]
    fn exec_v2_output_preserves_each_stream_and_terminal_metadata_once() {
        let restriction = ToolRestriction {
            bounds: ToolPolicyBounds::default(),
        };
        let descriptors = [
            guarded_exec_command_descriptor(restriction.clone()),
            guarded_write_stdin_descriptor(restriction),
        ];
        for (stdout, stderr) in [
            ("\tlet text = \"\\n\";\r\n", ""),
            ("", "error: 読み取り\n"),
            ("first\nlast", "warning\r\n"),
        ] {
            let output = render_result(
                ExecPollResult {
                    stdout: stdout.to_owned(),
                    stderr: stderr.to_owned(),
                    dropped_bytes: 0,
                    alive: false,
                    exit_code: Some(7),
                    wall_time_seconds: 0.25,
                },
                ExecSessionId::new(1).unwrap(),
                1024,
                "test-sandbox",
                Some(Duration::from_millis(40)),
            );
            assert_eq!(
                output,
                json!({
                    "stdout": stdout,
                    "stderr": stderr,
                    "alive": false,
                    "exit_code": 7,
                    "wall_time_seconds": 0.25,
                    "truncated": false,
                    "dropped_bytes": 0,
                    "sandbox_backend": "test-sandbox",
                })
            );
            for descriptor in &descriptors {
                descriptor.validate_output(&output).unwrap();
                let mut legacy = output.clone();
                legacy["output"] = json!(format!("{stdout}{stderr}"));
                assert!(descriptor.validate_output(&legacy).is_err());
            }
        }
    }

    #[test]
    fn exec_v2_output_keeps_poll_identity_and_shared_stream_budget() {
        let descriptor = guarded_write_stdin_descriptor(ToolRestriction {
            bounds: ToolPolicyBounds::default(),
        });
        for (capture_dropped, budget, stderr, total_dropped) in
            [(0, 4, "ef", 2), (9, 64, "cdef", 9), (0, 64, "cdef", 0)]
        {
            let output = render_result(
                ExecPollResult {
                    stdout: "ab".to_owned(),
                    stderr: "cdef".to_owned(),
                    dropped_bytes: capture_dropped,
                    alive: true,
                    exit_code: None,
                    wall_time_seconds: 0.5,
                },
                ExecSessionId::new(42).unwrap(),
                budget,
                "existing_session",
                Some(Duration::from_millis(53)),
            );
            descriptor.validate_output(&output).unwrap();
            assert_eq!(output["output_wait_ms"], 53);
            assert_eq!(output["stdout"], "ab");
            assert_eq!(output["stderr"], stderr);
            assert_eq!(output["session_id"], 42);
            assert_eq!(output["alive"], true);
            assert_eq!(output["truncated"], total_dropped > 0);
            assert_eq!(output["dropped_bytes"], total_dropped);
            assert!(output.get("exit_code").is_none());
            assert!(output.get("output").is_none());
        }
    }

    #[test]
    fn bounded_exec_output_keeps_stderr_and_each_streams_terminal_diagnostics() {
        let stdout = format!("build started\n{}\nbuild failed\n", "progress\n".repeat(32));
        let stderr = format!(
            "warning: deprecated\n{}\nerror: unavailable\n",
            "detail\n".repeat(32)
        );
        let output = render_result(
            ExecPollResult {
                stdout: stdout.clone(),
                stderr: stderr.clone(),
                dropped_bytes: 11,
                alive: false,
                exit_code: Some(9),
                wall_time_seconds: 0.1,
            },
            ExecSessionId::new(1).unwrap(),
            256,
            "test-sandbox",
            None,
        );
        let visible_stdout = output["stdout"].as_str().unwrap();
        let visible_stderr = output["stderr"].as_str().unwrap();
        assert!(visible_stdout.starts_with("build started\n"));
        assert!(visible_stdout.ends_with("build failed\n"));
        assert!(visible_stderr.starts_with("warning: deprecated\n"));
        assert!(visible_stderr.ends_with("error: unavailable\n"));
        assert!(visible_stdout.len() + visible_stderr.len() <= 256);
        let marker_bytes = 2 * "\n[... omitted ...]\n".len();
        assert_eq!(
            output["dropped_bytes"],
            11 + stdout.len() + stderr.len() - visible_stdout.len() - visible_stderr.len()
                + marker_bytes
        );
        assert_eq!(output["exit_code"], 9);
        assert_eq!(output["alive"], false);
        assert_eq!(output["truncated"], true);
    }

    #[test]
    fn bounded_exec_output_respects_utf8_and_tiny_or_exact_capacity() {
        let text = "初期🙂\n処理中\nошибка\n終端";
        for budget in 0..=text.len() + 1 {
            let (visible, omitted) = super::shorten_exec_output(text, budget);
            assert!(visible.len() <= budget);
            assert!(!visible.contains('\u{fffd}'));
            if budget >= text.len() {
                assert_eq!(visible, text);
                assert_eq!(omitted, 0);
            } else {
                assert!(omitted > 0);
                let pieces = visible.split("\n[... omitted ...]\n").collect::<Vec<_>>();
                let retained = pieces.iter().map(|piece| piece.len()).sum::<usize>();
                assert_eq!(omitted as usize + retained, text.len());
                assert!(text.ends_with(pieces.last().unwrap()));
                if pieces.len() == 2 {
                    assert!(text.starts_with(pieces[0]));
                }
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bounded_exec_output_reports_capture_and_render_loss_once_across_polls() {
        use crate::exec_process::{
            ExecSpawnSpec, ExecWaitMode, ExecWaitOptions, ProcessSupervisor,
        };
        use orchestral_core::agent_protocol::wire::RunId;
        use orchestral_core::tool_protocol::{
            CapabilityRequest, EffectScope, ToolOperationPlan, ToolOperationRisk,
        };
        use std::collections::BTreeSet;
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;

        let capacity = 128;
        let manager = ProcessSupervisor::new(capacity).unwrap();
        let run_id = RunId::new("bounded-output");
        let stdout = format!("start:{}:stdout-end", "x".repeat(4 * capacity));
        let stderr = format!("start:{}:stderr-end", "y".repeat(4 * capacity));
        let session = manager
            .spawn(ExecSpawnSpec {
                run_id: run_id.clone(),
                program: "/bin/sh".to_owned(),
                args: vec![
                    "-c".to_owned(),
                    concat!(
                        "printf '%s' \"$1\"; printf '%s' \"$2\" >&2; ",
                        "read value; printf done; printf fatal >&2; exit 7"
                    )
                    .to_owned(),
                    "bounded-output".to_owned(),
                    stdout.clone(),
                    stderr.clone(),
                ],
                cwd: std::fs::canonicalize(".").unwrap(),
                environment: Default::default(),
                tty: false,
                backend_starts_new_session: false,
                operation: ToolOperationPlan {
                    required_capabilities: CapabilityRequest::from_effects(BTreeSet::from([
                        EffectScope::Process,
                    ])),
                    risk: ToolOperationRisk::Routine,
                    session_approval_scope: None,
                    summary: "Exercise bounded command output".to_owned(),
                },
            })
            .await
            .unwrap();
        let cancellation = CancellationToken::new();
        let captured = manager
            .write_and_poll(
                &run_id,
                session,
                None,
                Duration::from_secs(1),
                &cancellation,
            )
            .await
            .unwrap();
        assert!(captured.alive);
        assert_eq!(captured.stdout.len(), capacity);
        assert_eq!(captured.stderr.len(), capacity);
        assert_eq!(
            captured.dropped_bytes as usize,
            stdout.len() + stderr.len() - 2 * capacity
        );
        let output = render_result(captured, session, capacity, "test", None);
        assert!(output.get("output_wait_ms").is_none());
        let kept_stdout = output["stdout"].as_str().unwrap();
        let kept_stderr = output["stderr"].as_str().unwrap();
        assert!(kept_stdout.ends_with(":stdout-end"));
        assert!(kept_stderr.ends_with(":stderr-end"));
        assert!(kept_stdout.len() + kept_stderr.len() <= capacity);
        let kept_bytes = kept_stdout.len() + kept_stderr.len() - 2 * "\n[... omitted ...]\n".len();
        assert_eq!(
            output["dropped_bytes"],
            stdout.len() + stderr.len() - kept_bytes
        );

        let empty = manager
            .write_and_poll(
                &run_id,
                session,
                None,
                Duration::from_millis(10),
                &cancellation,
            )
            .await
            .unwrap();
        let empty = render_result(empty, session, capacity, "test", None);
        assert_eq!(empty["alive"], true);
        assert_eq!(empty["session_id"], session.get());
        assert_eq!(empty["stdout"], "");
        assert_eq!(empty["stderr"], "");
        assert_eq!(empty["dropped_bytes"], 0);
        assert_eq!(empty["truncated"], false);

        let (final_output, continued) = manager
            .poll_with_stream_position(
                &run_id,
                session,
                Some(crate::exec_process::ExecInput {
                    chars: "finish\n",
                    close_stdin: false,
                }),
                ExecWaitOptions {
                    duration: Duration::from_secs(1),
                    mode: ExecWaitMode::Completion,
                    yield_requested: CancellationToken::new(),
                },
                &cancellation,
                None,
            )
            .await
            .unwrap();
        assert!(
            continued.stdout && continued.stderr,
            "an empty poll must not reset stream history"
        );
        assert!(
            !continued.stderr_fragment_only,
            "a capture gap must remain ambiguous"
        );
        let final_output = render_result(final_output, session, capacity, "test", None);
        assert_eq!(final_output["stdout"], "done");
        assert_eq!(final_output["stderr"], "fatal");
        assert_eq!(final_output["exit_code"], 7);
        assert_eq!(final_output["alive"], false);
        assert_eq!(final_output["dropped_bytes"], 0);
        assert!(manager.list(&run_id).unwrap().is_empty());
    }

    #[test]
    fn operation_classifier_distinguishes_read_mutating_and_destructive_commands() {
        let read = classify_command("ls -F");
        assert!(read.read_only);
        assert!(!read.destructive);
        assert!(!read.network);

        let build = classify_command("cargo test -p orchestral-runtime");
        assert!(!build.read_only);
        assert!(!build.destructive);
        assert!(!build.network);

        let destructive = classify_command("git reset --hard HEAD~1");
        assert!(destructive.destructive);

        let network = classify_command("curl https://example.com/status");
        assert!(network.network);

        for non_destructive in [
            "rg kill src/",
            "cargo test truncate",
            "git commit -m 'kill dead code'",
            "git branch -d old-branch",
            "git checkout -- src/lib.rs",
        ] {
            let classified = classify_command(non_destructive);
            assert!(!classified.destructive, "{non_destructive}: {classified:?}");
            assert!(!classified.network, "{non_destructive}: {classified:?}");
        }
        assert!(classify_command("rg ssh src/").read_only);
    }

    #[test]
    fn command_review_preserves_shell_boundaries_before_splitting_words() {
        for script in [
            "set -eu\nfolder=cache\nrm -rf \"$folder\"",
            "printf done;rm old",
            "printf done&&rmdir empty",
            "true||git reset --hard",
            "echo x|rm old",
            "true & rm old",
            "echo ready # don't omit the next line\nrm old",
            "sh -c 'echo ready\nrm old'",
            "true && (rm old)",
        ] {
            let operation = classify_command(script);
            assert!(operation.destructive && !operation.read_only, "{script}");
        }
        for script in ["pwd\ncurl https://example.com", "true&&ssh host"] {
            let operation = classify_command(script);
            assert!(operation.network && !operation.read_only, "{script}");
        }
        for script in [
            "printf 'example\nrm old'",
            "echo \"a;rm old\"",
            "echo \\; rm old",
            "printf '%s' ';' rm old",
            "echo ready # nothing; rm old",
            "echo \\\nrm old",
        ] {
            assert!(!classify_command(script).destructive, "{script}");
        }
        for script in ["pwd&printf x", "pwd&", "(pwd)"] {
            assert!(!classify_command(script).read_only, "{script}");
        }
        for script in ["rg -F 'foo()' src", r"rg -F foo\(\) src", "rg -F 'a&b' src"] {
            assert!(classify_command(script).read_only, "{script}");
        }
    }

    #[test]
    fn read_only_classifier_rejects_shell_composition_that_can_write() {
        assert!(!classify_command("ls > inventory.txt").read_only);
        assert!(!classify_command("find . -delete").read_only);
        assert!(classify_command("find . -delete").destructive);
        assert!(!classify_command("rg TODO | head").read_only);
        assert!(!classify_command("sh -c 'rm -rf target'").read_only);
        assert!(!classify_command("eval 'touch owned'").read_only);
        assert!(!classify_command("sed 'e touch owned' input.txt").read_only);
    }

    #[test]
    fn sdk_descriptors_are_safe_by_default_and_cli_opt_in_is_explicit() {
        let bounds = ToolPolicyBounds {
            approval: ApprovalPolicy::NotRequired,
            ..ToolPolicyBounds::default()
        };
        let restriction = ToolRestriction { bounds };

        assert_eq!(
            guarded_exec_command_descriptor(restriction.clone())
                .restriction
                .bounds
                .approval,
            ApprovalPolicy::Required
        );
        assert_eq!(
            guarded_write_stdin_descriptor(restriction.clone())
                .restriction
                .bounds
                .approval,
            ApprovalPolicy::Required
        );
        assert_eq!(
            workspace_exec_command_descriptor(restriction.clone())
                .restriction
                .bounds
                .approval,
            ApprovalPolicy::NotRequired
        );
        assert_eq!(
            workspace_write_stdin_descriptor(restriction)
                .restriction
                .bounds
                .approval,
            ApprovalPolicy::NotRequired
        );
    }

    #[test]
    fn exec_schema_exposes_only_available_host_escalation() {
        use orchestral_core::tool_protocol::EffectScope;

        let mut bounds = ToolPolicyBounds {
            allowed_effects: exec_effects(),
            approval: ApprovalPolicy::NotRequired,
            ..Default::default()
        };
        bounds.allowed_effects.remove(&EffectScope::HostExecution);
        let restriction = ToolRestriction { bounds };
        for descriptor in [
            workspace_exec_command_descriptor(restriction.clone()),
            guarded_exec_command_descriptor(restriction.clone()),
        ] {
            descriptor
                .model_schema
                .validate_arguments(&json!({
                    "cmd":"echo ready", "workdir":"subdirectory", "tty":true,
                    "wait_mode":"output", "yield_time_ms":1, "max_output_tokens":16,
                }))
                .unwrap();
            for unavailable in [
                json!({"cmd":"echo ready", "sandbox_permissions":"require_escalated", "justification":"requested operation"}),
                json!({"cmd":"echo ready", "justification":"requested operation"}),
            ] {
                assert!(descriptor
                    .model_schema
                    .validate_arguments(&unavailable)
                    .is_err());
            }
            assert!(!descriptor
                .model_schema
                .description
                .contains("require_escalated"));
            assert!(!descriptor
                .model_schema
                .description
                .contains("justification"));
            assert!(!descriptor
                .effect_scopes
                .contains(&EffectScope::HostExecution));
        }
        let sandbox_only = workspace_exec_command_descriptor(restriction.clone());
        let mut enabled = restriction;
        enabled
            .bounds
            .allowed_effects
            .insert(EffectScope::HostExecution);
        let dual = workspace_exec_command_descriptor(enabled.clone());
        dual.model_schema
            .validate_arguments(&json!({"cmd":"echo ready"}))
            .unwrap();
        dual.model_schema
            .validate_arguments(&json!({"cmd":"echo ready", "sandbox_permissions":"use_default"}))
            .unwrap();
        dual.model_schema.validate_arguments(&json!({
            "cmd":"echo ready", "sandbox_permissions":"require_escalated", "justification":"requested operation",
        })).unwrap();
        assert!(dual.model_schema.description.contains("require_escalated"));
        // The existing recovery digest includes the projected schema, even if
        // a caller were to keep the underlying Host restrictions identical.
        let mut same_authority = dual.clone();
        same_authority.model_schema = sandbox_only.model_schema;
        assert_ne!(same_authority.digest().unwrap(), dual.digest().unwrap());
        let host_only = approved_host_exec_command_descriptor(enabled);
        assert_eq!(
            host_only.restriction.bounds.approval,
            ApprovalPolicy::Required
        );
        assert!(host_only
            .model_schema
            .validate_arguments(&json!({"cmd":"echo ready"}))
            .is_err());
        assert!(host_only
            .model_schema
            .validate_arguments(
                &json!({"cmd":"echo ready", "sandbox_permissions":"require_escalated"})
            )
            .is_err());
        host_only.model_schema.validate_arguments(&json!({
            "cmd":"echo ready", "sandbox_permissions":"require_escalated", "justification":"requested operation",
        })).unwrap();
    }

    #[tokio::test]
    async fn exec_planner_rejects_explicit_and_implicit_host_execution_without_authority() {
        use super::{CommandEnvironmentSnapshot, GuardedExecCommandExecutor, ProcessSupervisor};
        use crate::tool_runtime::GuardedToolExecutor;
        use orchestral_core::agent_protocol::wire::RunId;
        use orchestral_core::tool_protocol::{
            EffectScope, EffectiveToolPolicy, HostToolPolicy, RunToolGrant, ToolCallId,
            ToolInvocation, ToolOutcome,
        };

        let directory = tempfile::tempdir().unwrap();
        let workspace = std::fs::canonicalize(directory.path()).unwrap();
        let outside = tempfile::tempdir().unwrap();
        let manager = std::sync::Arc::new(ProcessSupervisor::new(1024).unwrap());
        let executor = GuardedExecCommandExecutor::new(
            manager,
            std::env::current_exe().unwrap(),
            [],
            [],
            CommandEnvironmentSnapshot::default(),
        )
        .unwrap();
        let mut bounds = ToolPolicyBounds {
            allowed_effects: exec_effects(),
            ..Default::default()
        };
        bounds
            .filesystem
            .readable_roots
            .insert(workspace.to_string_lossy().into_owned());
        bounds.filesystem.writable_roots = bounds.filesystem.readable_roots.clone();
        let descriptor = workspace_exec_command_descriptor(ToolRestriction {
            bounds: bounds.clone(),
        });
        bounds.allowed_effects.remove(&EffectScope::HostExecution);
        let policy = EffectiveToolPolicy::resolve(
            &HostToolPolicy {
                bounds: bounds.clone(),
            },
            &RunToolGrant { bounds },
            &descriptor.restriction,
        )
        .unwrap();
        for (arguments, wrong_directory) in [
            (
                json!({"cmd":"echo denied", "sandbox_permissions":"require_escalated", "justification":"requested operation"}),
                false,
            ),
            (json!({"cmd":"echo denied", "workdir":outside.path()}), true),
            (json!({"cmd":"echo denied", "workdir":".."}), true),
        ] {
            // Deliberately use the broader schema and invoke the planner directly:
            // hiding model fields must not become the authorization boundary.
            descriptor
                .model_schema
                .validate_arguments(&arguments)
                .unwrap();
            let result = executor.plan_operation(
                &ToolInvocation {
                    run_id: RunId::new("host-ceiling"),
                    call_id: ToolCallId::new("denied"),
                    tool_id: descriptor.tool_id.clone(),
                    arguments,
                },
                &descriptor,
                &policy,
            );
            let Err(ToolOutcome::Rejected { code, message, .. }) = result else {
                panic!("expected denial, got {result:?}");
            };
            assert_eq!(code, "exec_host_execution_denied");
            assert_eq!(message.contains("workdir"), wrong_directory, "{message}");
            assert_eq!(
                message.contains("Omit workdir"),
                wrong_directory,
                "{message}"
            );
            assert!(!message.contains(outside.path().to_str().unwrap()));
            assert!(!message.contains(workspace.parent().unwrap().to_str().unwrap()));
        }
    }

    #[test]
    fn approval_preview_keeps_the_dangerous_tail_and_marks_omissions() {
        let payload = format!("{}rm -rf important", "safe ".repeat(80));
        let preview = display_payload(&payload);
        assert!(preview.contains("chars omitted"));
        assert!(preview.ends_with("rm -rf important"));
    }
}
