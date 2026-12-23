//! Opt-in completion requirement. Only a guarded, committed process outcome
//! can satisfy it. Never dispatch a command or parse model-visible output here.
use super::*;
use crate::tool_runtime::ProcessObservation;
use crate::tools::{EXEC_COMMAND_ID, WRITE_STDIN_ID};
use orchestral_core::tool_effect::{ToolEffectKey, ToolEffectPhase};
use orchestral_core::tool_protocol::EffectScope;
use serde_json::Value;

/// Host-selected command required for delivery in each Run on this provider.
/// The command and directory are disclosed to the model. Do not embed secrets.
#[derive(Debug, Clone, serde::Serialize)]
pub struct CommandVerification {
    /// Exact command string passed to exec_command.
    pub command: String,
    /// Absolute workspace path selected by the Host.
    pub workdir: String,
    /// Set only when the executor's default directory is this workspace.
    pub allow_default_workdir: bool,
}

impl CommandVerification {
    pub(super) fn validate(&self, tools: Option<&GenericTools>) -> Result<(), AgentProtocolError> {
        if self.command.trim().is_empty() || !std::path::Path::new(&self.workdir).is_absolute() {
            return Err(AgentProtocolError::new(
                AgentProtocolErrorCode::InvalidSpec,
                "verification requires a command and an absolute workspace directory",
            ));
        }
        let id = tools
            .map(|tools| tools.runtime.resolve_tool_id("exec_command"))
            .transpose()
            .map_err(tool_runtime_error)?
            .flatten();
        if id.as_ref().map(|id| id.as_str()) != Some(EXEC_COMMAND_ID) {
            return Err(AgentProtocolError::new(
                AgentProtocolErrorCode::InvalidSpec,
                "verification requires the built-in exec_command tool",
            ));
        }
        Ok(())
    }

    pub(super) fn instruction(&self) -> String {
        let args = serde_json::json!({
            "cmd": self.command, "workdir": self.workdir,
            "tty": false, "stdin_open": false,
        });
        format!(
            "Host verification required for this Run. After your last change or other command, \
             run exec_command non-interactively with these exact arguments: {args}. \
             Wait for exit code 0. If still running, poll its session with write_stdin and empty chars. \
             Investigate failures, fix and rerun within budget. If blocked, explain the blocker. \
             All Host permissions and approvals still apply."
        )
    }

    fn matches(&self, args: &Value) -> bool {
        args["cmd"] == self.command
            && args["tty"] != true
            && args["stdin_open"] != true
            && match args.get("workdir") {
                None => self.allow_default_workdir,
                Some(path) => path == &self.workdir || (self.allow_default_workdir && path == "."),
            }
    }
}

#[derive(Default, PartialEq)]
enum Evidence {
    #[default]
    Missing,
    Pending(u64),
    Passed,
    Failed(i64),
    Stale,
    Unavailable,
}

impl Evidence {
    fn observe(result: &ProcessObservation) -> Self {
        match (result.alive, result.exit_code, result.session_id) {
            (false, Some(0), None) => Self::Passed,
            (false, Some(code), None) => Self::Failed(code),
            (true, None, Some(id)) => Self::Pending(id),
            _ => Self::Unavailable,
        }
    }

    fn invalidate(&mut self) {
        if matches!(self, Self::Passed | Self::Pending(_)) {
            *self = Self::Stale;
        }
    }

    fn issue(self) -> Option<String> {
        Some(match self {
            Self::Passed => return None,
            Self::Missing => {
                "verification_missing: run the exact verification command in the primary workspace with tty and stdin_open off"
                    .into()
            }
            Self::Failed(code) => {
                format!("verification_failed: verification command exited with code {code}")
            }
            Self::Pending(_) => {
                "verification_pending: the command has no final exit status yet".into()
            }
            Self::Stale => {
                "verification_stale: rerun verification after the last potentially mutating tool"
                    .into()
            }
            Self::Unavailable => {
                "verification_unavailable: could not confirm a committed command result".into()
            }
        })
    }
}

pub(super) async fn issue(inner: &GenericInner, request: &AgentStartRequest) -> Option<String> {
    let requirement = inner.config.verification.as_ref()?;
    let Some(tools) = &inner.tools else {
        return Evidence::Unavailable.issue();
    };
    let spec = &request.run.spec;
    let Ok(records) = inner.session_journal.load_session(&spec.session_id).await else {
        return Evidence::Unavailable.issue();
    };
    // Session exchanges give dispatch order across batches and recovery. Each
    // exchange already validates the pairing of call IDs and tool results.
    let mut evidence = Evidence::Missing;
    let mut seen = BTreeSet::new();
    let mut live = BTreeSet::new();
    for record in records.iter().filter(|r| r.run_id == spec.run_id) {
        let assistant = match &record.payload {
            AgentSessionEvent::ToolExchangeCommitted { assistant, .. } => assistant,
            AgentSessionEvent::EffectUncertaintyCommitted { .. } => {
                return Evidence::Unavailable.issue()
            }
            _ => continue,
        };
        for item in &assistant.content {
            let ModelContent::ToolCall {
                call_id,
                name,
                arguments,
                ..
            } = item
            else {
                continue;
            };
            if matches!(
                name.as_str(),
                SKILL_READ_TOOL_NAME | REQUEST_INPUT_TOOL_NAME
            ) {
                continue;
            }
            // An effect replay is not a new execution after an edit.
            if !seen.insert(call_id.as_str()) {
                return Evidence::Unavailable.issue();
            }
            let check = name == "exec_command" && requirement.matches(arguments);
            if evidence == Evidence::Missing
                && !matches!(name.as_str(), "exec_command" | "write_stdin")
            {
                continue;
            }
            let key = ToolEffectKey::new(spec.run_id.clone(), ToolCallId::new(call_id.as_str()));
            let effect = match tools.runtime.inspect_effect(&key).await {
                Ok(Some(effect)) => effect,
                Ok(None) => {
                    // e.g. workflows or calls rejected before preparation
                    evidence.invalidate();
                    if check {
                        evidence = Evidence::Unavailable;
                    }
                    continue;
                }
                Err(_) => return Evidence::Unavailable.issue(),
            };
            let invocation = &effect.prepared.invocation;
            if effect.key != key
                || invocation.run_id != key.run_id
                || invocation.call_id != key.call_id
                || invocation.arguments != *arguments
            {
                return Evidence::Unavailable.issue();
            }
            let ToolEffectPhase::Committed { outcome, .. } = effect.phase else {
                return Evidence::Unavailable.issue();
            };
            let id = invocation.tool_id.as_str();
            let poll = id == WRITE_STDIN_ID
                && name == "write_stdin"
                && matches!(evidence, Evidence::Pending(session) if arguments["session_id"] == session)
                && arguments.get("chars").is_none_or(|chars| chars == "");
            let verification = (check && id == EXEC_COMMAND_ID) || poll;
            if !verification
                && effect.prepared.effect_scopes.iter().all(|scope| {
                    matches!(
                        scope,
                        EffectScope::FilesystemRead
                            | EffectScope::SessionRead
                            | EffectScope::ArtifactRead
                            | EffectScope::EnvironmentRead
                            | EffectScope::SecretRead
                    )
                })
                && !effect.prepared.effect_scopes.is_empty()
            {
                continue;
            }
            evidence.invalidate();
            if !matches!(id, EXEC_COMMAND_ID | WRITE_STDIN_ID) {
                continue;
            }
            let result = match outcome {
                ToolOutcome::Completed {
                    output: ToolOutput::Inline(value),
                } => ProcessObservation::deserialize(&value).ok(),
                ToolOutcome::Completed {
                    output: ToolOutput::Artifact(artifact),
                } => tools.runtime.inspect_process_artifact(&artifact).await,
                _ => {
                    if verification {
                        evidence = Evidence::Unavailable;
                    }
                    continue;
                }
            };
            let Some(result) = result else {
                return Evidence::Unavailable.issue();
            };
            let observed = Evidence::observe(&result);
            if let Evidence::Pending(session) = observed {
                if poll && arguments["session_id"] != session {
                    return Evidence::Unavailable.issue();
                }
                live.insert(session);
            } else if id == WRITE_STDIN_ID && !result.alive {
                if let Some(session) = arguments["session_id"].as_u64() {
                    live.remove(&session);
                }
            }
            if verification {
                evidence = observed;
            }
        }
    }
    // Other still-running commands could keep changing the workspace.
    if evidence == Evidence::Passed && !live.is_empty() {
        evidence = Evidence::Stale;
    }
    evidence.issue()
}
