//! Opt-in completion requirement. Only a guarded, committed process outcome
//! can satisfy it. Never dispatch a command or parse model-visible output here.
use super::process_status::ProcessStatus;
use super::*;
use crate::tool_runtime::VerificationCapture;
use crate::tools::{CommandLaunch, EXEC_COMMAND_ID, WRITE_STDIN_ID};
use orchestral_core::tool_effect::{ToolEffectKey, ToolEffectPhase};
use orchestral_core::tool_protocol::EffectScope;
use serde_json::Value;

// Closing a pipe can cause the child to act even when no bytes are sent.
// A malformed historical argument cannot establish a passive observation.
pub(super) fn is_stdin_poll(args: &Value) -> bool {
    matches!(crate::tools::session_input(args), Ok(None))
}

// The executor defaults to output mode on a terminal. A short requested
// wait only limits observation time and does not change the mode.
pub(super) fn completion_poll(args: &Value, output_wait: bool) -> bool {
    match args.get("wait_mode") {
        Some(mode) => mode == "completion",
        None => !output_wait,
    }
}

/// Host-selected command required for delivery in each Run on this provider.
/// The model sees the command and, when required, its directory. Do not embed secrets.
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
        let mut args = serde_json::json!({ "cmd": self.command });
        if !self.allow_default_workdir {
            args["workdir"] = serde_json::json!(self.workdir);
        }
        format!(
            "Host verification required for this Run. After your last change or other command, \
             run exec_command non-interactively with these exact arguments: {args}. \
             Wait for exit code 0. Empty or entirely ignored test suites do not verify a change. If still running, poll its session with write_stdin without sending input or closing stdin. \
             Investigate failures, fix and rerun within budget. If blocked, explain the blocker. \
             All Host permissions and approvals still apply."
        )
    }

    fn matches(&self, args: &Value) -> bool {
        args["cmd"] == self.command
            && args.get("session").is_none()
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
    FailedReport,
    EmptyTests,
    IncompleteTests,
    Stale,
    Unavailable,
}

impl Evidence {
    fn invalidate(&mut self) {
        if matches!(self, Self::Passed | Self::Pending(_)) {
            *self = Self::Stale;
        }
    }

    fn issue(self) -> Option<String> {
        Some(match self {
            Self::Passed => return None,
            Self::Missing => {
                "verification_missing: run the exact verification command in the primary workspace in the foreground without a session"
                    .into()
            }
            Self::FailedReport => {
                "verification_failed: verification command exited 0 but its test report records a failure".into()
            }
            Self::EmptyTests => {
                "verification_empty: command exited 0 without a confirmed passing test. Check filters, skips, TODOs, expected failures and subtest results".into()
            }
            Self::IncompleteTests => {
                "verification_incomplete: could not confirm all exact test selections. Check names, ignored tests and per-test output".into()
            }
            Self::Failed(code) => {
                format!("verification_failed: verification command exited with code {code}")
            }
            Self::Pending(session) => format!(
                "verification_pending: the required command has no recorded exit status for session_id={session}"
            ),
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

fn assess_exit(code: i64, check: Option<(&VerificationCapture, &CommandVerification)>) -> Evidence {
    if code != 0 {
        return Evidence::Failed(code);
    }
    let Some((capture, requirement)) = check else {
        return Evidence::Passed;
    };
    if capture.failed_report(&requirement.command) {
        Evidence::FailedReport
    } else if capture.empty_tests_for(&requirement.command) {
        Evidence::EmptyTests
    } else if capture.incomplete_exact_selection(&requirement.command) {
        Evidence::IncompleteTests
    } else {
        Evidence::Passed
    }
}

fn has_skip_receipt(tool: &ModelMessage, call_id: &ModelToolCallId) -> bool {
    let mut paired = tool.content.iter().filter(
        |item| matches!(item, ModelContent::ToolResult { call_id: id, .. } if id == call_id),
    );
    paired.next() == Some(&undispatched_call(call_id.clone())) && paired.next().is_none()
}

pub(super) async fn issue(inner: &GenericInner, request: &AgentStartRequest) -> Option<String> {
    let requirement = inner.config.verification.as_ref()?;
    let Some(tools) = &inner.tools else {
        return Evidence::Unavailable.issue();
    };
    let spec = &request.run.spec;
    let Ok(records) = inner
        .session_journal
        .load_checked_session(&spec.session_id)
        .await
    else {
        return Evidence::Unavailable.issue();
    };
    // Session exchanges give dispatch order across batches and recovery. Each
    // exchange already validates the pairing of call IDs and tool results.
    let mut evidence = Evidence::Missing;
    let mut capture = VerificationCapture::default();
    let mut seen = BTreeSet::new();
    let mut live = BTreeSet::new();
    for record in records.iter().filter(|r| r.run_id == spec.run_id) {
        let (assistant, tool) = match &record.payload {
            AgentSessionEvent::ToolExchangeCommitted {
                assistant, tool, ..
            } => (assistant, tool),
            AgentSessionEvent::EffectUncertaintyCommitted { .. } => {
                return Evidence::Unavailable.issue()
            }
            _ => continue,
        };
        let mut interrupted_suffix = false;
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
            let effect = tools.runtime.inspect_effect(&key).await;
            // Only a committed, still-running check or exit poll stops serial
            // dispatch here. Its exact skip receipts can preserve Pending,
            // never establish success or excuse a later exchange.
            if interrupted_suffix && matches!(effect, Ok(None)) && has_skip_receipt(tool, call_id) {
                continue;
            }
            let was_interrupted = interrupted_suffix;
            let effect = match effect {
                Ok(Some(effect)) => effect,
                // A preflight rejection has no effect record. Only a Host-attested
                // passive read and its paired error can leave prior proof intact.
                // Never use result text to infer whether a command ran.
                Ok(None)
                    if !check
                        && tools.runtime.observation_only(name)
                        && tool.content.iter().any(|item| {
                            matches!(item,
                        ModelContent::ToolResult { call_id: id, is_error: true, .. }
                            if id == call_id)
                        }) =>
                {
                    continue
                }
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
            if id == WRITE_STDIN_ID && arguments.get("action").is_some() && is_stdin_poll(arguments)
            {
                let ToolOutcome::Completed { output } = &outcome else {
                    continue;
                };
                let Some(batch) = super::process_status::ProcessBatch::inspect(
                    tools.runtime.as_ref(),
                    arguments,
                    output,
                )
                .await
                else {
                    return Evidence::Unavailable.issue();
                };
                for (session, row) in batch.finished {
                    if matches!(evidence,Evidence::Pending(p) if session==p) {
                        if arguments["action"] == "list" {
                            continue;
                        }
                        let Some(code) = row["exit_code"].as_i64() else {
                            return Evidence::Unavailable.issue();
                        };
                        capture = VerificationCapture::default();
                        capture.observe(&row);
                        evidence = if code != 0 {
                            Evidence::Failed(code)
                        } else if !capture.is_complete() {
                            Evidence::Unavailable
                        } else {
                            assess_exit(code, Some((&capture, requirement)))
                        };
                        interrupted_suffix = false;
                    }
                    live.remove(&session);
                }
                if let Evidence::Pending(session) = evidence {
                    interrupted_suffix |= batch.pending.contains(&session)
                        && matches!(arguments["action"].as_str(), Some("wait_all" | "wait_any"));
                }
                continue;
            }
            let poll = id == WRITE_STDIN_ID
                && name == "write_stdin"
                && matches!(evidence, Evidence::Pending(session) if arguments["session_id"] == session)
                && is_stdin_poll(arguments);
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
            // Reads between a live exit poll and a deferred write leave that
            // wait intact. Only another process observation can settle it.
            interrupted_suffix = false;
            evidence.invalidate();
            if !matches!(id, EXEC_COMMAND_ID | WRITE_STDIN_ID) {
                continue;
            }
            let ToolOutcome::Completed { output } = outcome else {
                if verification {
                    evidence = Evidence::Unavailable;
                }
                continue;
            };
            if verification && !poll {
                capture = VerificationCapture::default();
            }
            let observed = match ProcessStatus::observe(
                tools.runtime.as_ref(),
                &output,
                verification.then_some(&mut capture),
            )
            .await
            {
                Some(ProcessStatus::Running {
                    id: session,
                    output_wait,
                }) => {
                    if poll && arguments["session_id"] != session {
                        return Evidence::Unavailable.issue();
                    }
                    interrupted_suffix = verification
                        && if poll {
                            // A later sample of the same pending session cannot
                            // release an earlier completion wait in this batch.
                            was_interrupted || completion_poll(arguments, output_wait)
                        } else {
                            CommandLaunch::parse(arguments)
                                .is_ok_and(|launch| launch.implicit_foreground(arguments))
                        };
                    live.insert(session);
                    Evidence::Pending(session)
                }
                Some(ProcessStatus::Exited(code)) => {
                    if id == WRITE_STDIN_ID {
                        if let Some(session) = arguments["session_id"].as_u64() {
                            live.remove(&session);
                        }
                    }
                    assess_exit(code, verification.then_some((&capture, requirement)))
                }
                None => return Evidence::Unavailable.issue(),
            };
            if verification {
                evidence = observed;
            }
        }
    }
    // Other still-running commands could keep changing the workspace.
    if matches!(evidence, Evidence::Passed | Evidence::Stale) {
        if let Some(session) = live.first() {
            return Some(format!(
                "verification_stale: no exit recorded for session_id={session}. Wait for outstanding commands to finish before running verification"
            ));
        }
    }
    evidence.issue()
}

#[cfg(test)]
mod tests {
    use super::{completion_poll, has_skip_receipt, is_stdin_poll, undispatched_call};
    use orchestral_core::model_protocol::{ModelContent, ModelMessage, ModelRole, ModelToolCallId};
    use serde_json::json;

    #[test]
    fn a_short_completion_window_is_distinct_from_an_output_poll() {
        let args = json!({"session_id": 3, "yield_time_ms": 1});
        assert!(completion_poll(&args, false));
        // A terminal defaults to output mode, even without an explicit mode.
        assert!(!completion_poll(&args, true));
        assert!(!completion_poll(
            &json!({"session_id": 3, "wait_mode": "output"}),
            false
        ));
        assert!(completion_poll(
            &json!({"session_id": 3, "wait_mode": "completion"}),
            false
        ));
    }

    #[test]
    fn only_a_unique_exact_undispatched_receipt_matches() {
        let id = ModelToolCallId::new("writer");
        let mut tool = ModelMessage {
            role: ModelRole::Tool,
            content: vec![undispatched_call(id.clone())],
        };
        assert!(has_skip_receipt(&tool, &id));
        assert!(!has_skip_receipt(&tool, &ModelToolCallId::new("other")));
        let ModelContent::ToolResult { result, .. } = &mut tool.content[0] else {
            unreachable!()
        };
        result["message"] = json!("different rejection");
        assert!(!has_skip_receipt(&tool, &id));
        tool.content.insert(0, undispatched_call(id.clone()));
        assert!(!has_skip_receipt(&tool, &id));
    }

    #[test]
    fn only_observation_can_continue_a_pending_verification() {
        for args in [
            json!({"session_id":1}),
            json!({"session_id":1, "chars":"", "close_stdin":false, "wait_mode":"completion"}),
        ] {
            assert!(is_stdin_poll(&args));
        }
        for args in [
            json!({"session_id":1, "chars":"input"}),
            json!({"session_id":1, "close_stdin":true}),
            json!({"session_id":1, "chars":"", "close_stdin":true}),
            json!({"session_id":1, "chars":null}),
            json!({"session_id":1, "close_stdin":"false"}),
        ] {
            assert!(!is_stdin_poll(&args));
        }
    }
}
