//! Run-local evidence about observed command output, independent of required
//! verification. An empty report says nothing about any other command.
use super::process_status::ProcessStatus;
use super::*;
use crate::tool_runtime::VerificationCapture;
use crate::tools::{EXEC_COMMAND_ID, WRITE_STDIN_ID};
use orchestral_core::tool_effect::{ToolEffectKey, ToolEffectPhase};

/// Non-blocking delivery issue for the built-in Agent. The message never
/// includes command arguments, model text or tool-supplied strings.
pub const EMPTY_TEST_REPORT_NOTICE: &str = "test_report_empty: An exit-0 command printed a test report with no confirmed passing tests. Do not count that report as a pass.";

// Each capture already has a combined 1 MiB limit. Bound concurrent captures
// independently of the number of sessions a custom tool runtime permits.
const MAX_PENDING: usize = 8;
// No optional store lookup may hold up the Run indefinitely. Share the
// artifact wait allowance across all commands in the Run.
const IO_BUDGET: Duration = Duration::from_millis(250);

#[derive(Default)]
pub(super) struct TestReports {
    pending: BTreeMap<u64, (String, VerificationCapture)>,
    seen: BTreeSet<ToolCallId>,
    artifact_wait: Duration,
    empty: bool,
}

impl TestReports {
    pub(super) fn issue(&self) -> Option<&'static str> {
        self.empty.then_some(EMPTY_TEST_REPORT_NOTICE)
    }

    // Observe the guarded outcome before model projection. A partial capture,
    // a poll without a known start or an interactive input cannot qualify.
    pub(super) async fn observe(
        &mut self,
        runtime: &dyn AgentToolRuntime,
        invocation: &ToolInvocation,
        outcome: &ToolOutcome,
    ) {
        if self.empty
            || !matches!(
                invocation.tool_id.as_str(),
                EXEC_COMMAND_ID | WRITE_STDIN_ID
            )
            || !self.seen.insert(invocation.call_id.clone())
        {
            return;
        }
        let args = &invocation.arguments;
        let (prior, command, mut capture) = match invocation.tool_id.as_str() {
            EXEC_COMMAND_ID => {
                let Some(cmd) = args["cmd"].as_str() else {
                    return;
                };
                (None, cmd.to_owned(), VerificationCapture::default())
            }
            WRITE_STDIN_ID => {
                let Some(id) = args["session_id"].as_u64() else {
                    return;
                };
                let Some((command, capture)) = self.pending.remove(&id) else {
                    return;
                };
                if args.get("chars").is_some_and(|s| s != "") {
                    return;
                }
                (Some(id), command, capture)
            }
            _ => return,
        };
        let ToolOutcome::Completed { output } = outcome else {
            return;
        };
        let observe = ProcessStatus::observe(runtime, output, Some(&mut capture));
        let status = if matches!(output, ToolOutput::Artifact(_)) {
            let left = IO_BUDGET.saturating_sub(self.artifact_wait);
            if left.is_zero() {
                return;
            }
            let start = tokio::time::Instant::now();
            let result = tokio::time::timeout(left, observe).await;
            self.artifact_wait += start.elapsed();
            result.ok().flatten()
        } else {
            observe.await
        };
        match status {
            Some(ProcessStatus::Running(id)) if prior.is_none_or(|p| p == id) => {
                if self.pending.remove(&id).is_none() && self.pending.len() < MAX_PENDING {
                    self.pending.insert(id, (command, capture));
                }
            }
            Some(ProcessStatus::Exited(0)) if capture.empty_tests_for(&command) => {
                self.empty = true;
                self.pending.clear();
            }
            _ => {}
        }
    }

    // Only a recovered Run needs to read old effects. Use the committed
    // exchanges in dispatch order, never render text or redispatch a tool.
    pub(super) async fn restore(
        &mut self,
        inner: &GenericInner,
        request: &AgentStartRequest,
        cancellation: &CancellationToken,
    ) {
        tokio::select! {
            _ = cancellation.cancelled() => {},
            _ = tokio::time::timeout(IO_BUDGET, self.replay(inner, request)) => {},
        }
        // An interrupted process cannot be joined to a new session with a
        // recycled number. Already completed reports remain observations.
        self.pending.clear();
    }

    async fn replay(&mut self, inner: &GenericInner, request: &AgentStartRequest) {
        let Some(tools) = &inner.tools else { return };
        let spec = &request.run.spec;
        let Ok(records) = inner
            .session_journal
            .load_checked_session(&spec.session_id)
            .await
        else {
            return;
        };
        for record in records.iter().filter(|r| r.run_id == spec.run_id) {
            let assistant = match &record.payload {
                AgentSessionEvent::ToolExchangeCommitted { assistant, .. } => assistant,
                AgentSessionEvent::EffectUncertaintyCommitted { .. } => {
                    self.pending.clear();
                    continue;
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
                let id = match name.as_str() {
                    "exec_command" => EXEC_COMMAND_ID,
                    "write_stdin" => WRITE_STDIN_ID,
                    _ => continue,
                };
                let key =
                    ToolEffectKey::new(spec.run_id.clone(), ToolCallId::new(call_id.as_str()));
                let Ok(Some(effect)) = tools.runtime.inspect_effect(&key).await else {
                    self.pending.clear();
                    continue;
                };
                let invocation = &effect.prepared.invocation;
                let ToolEffectPhase::Committed { outcome, .. } = &effect.phase else {
                    self.pending.clear();
                    continue;
                };
                if effect.key != key
                    || invocation.call_id != key.call_id
                    || invocation.run_id != key.run_id
                    || invocation.tool_id.as_str() != id
                    || invocation.arguments != *arguments
                {
                    self.pending.clear();
                    continue;
                }
                self.observe(tools.runtime.as_ref(), invocation, outcome)
                    .await;
                if self.empty {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orchestral_core::tool_protocol::{
        HostApprovalVerifier, HostToolPolicy, InMemoryApprovalCapabilityStore, ToolId,
        ToolPolicyBounds,
    };
    use serde_json::{json, Value};

    const START: &str = "running 0 te";
    const END: &str = "sts\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n";

    fn runtime() -> impl AgentToolRuntime {
        crate::GuardedToolRuntime::new(
            HostToolPolicy {
                bounds: ToolPolicyBounds::default(),
            },
            HostApprovalVerifier::new(
                b"0123456789abcdef0123456789abcdef",
                InMemoryApprovalCapabilityStore::default(),
            )
            .unwrap(),
        )
        .unwrap()
    }

    fn call(id: &str, tool: &str, arguments: Value) -> ToolInvocation {
        ToolInvocation {
            call_id: ToolCallId::new(id),
            run_id: RunId::new("run"),
            tool_id: ToolId::new(tool),
            arguments,
        }
    }

    fn result(text: &str, session: Option<u64>, truncated: bool) -> ToolOutcome {
        ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":session.is_some(), "exit_code":session.is_none().then_some(0),
                "session_id":session, "stdout":text, "stderr":"",
                "dropped_bytes":0, "truncated":truncated
            })),
        }
    }

    #[tokio::test]
    async fn interleaving_and_replaying_a_poll_preserves_the_complete_report() {
        let rt = runtime();
        let mut reports = TestReports::default();
        let start = call("start", EXEC_COMMAND_ID, json!({"cmd":"a"}));
        reports
            .observe(&rt, &start, &result("", Some(1), false))
            .await;
        let poll = call("read", WRITE_STDIN_ID, json!({"session_id":1}));
        for _ in 0..2 {
            reports
                .observe(&rt, &poll, &result(START, Some(1), false))
                .await;
        }
        let other = call("other", EXEC_COMMAND_ID, json!({"cmd":"b"}));
        reports
            .observe(&rt, &other, &result("unrelated output", Some(2), false))
            .await;
        assert!(reports.issue().is_none());
        let last = call("end", WRITE_STDIN_ID, json!({"session_id":1,"chars":""}));
        reports.observe(&rt, &last, &result(END, None, false)).await;
        assert_eq!(reports.issue(), Some(EMPTY_TEST_REPORT_NOTICE));
        assert!(reports.pending.is_empty());
    }

    #[tokio::test]
    async fn partial_or_interactive_reports_and_unrelated_tools_do_not_warn() {
        let rt = runtime();
        let text = format!("{START}{END}");
        let mut reports = TestReports::default();
        let fake = call("fake", "outside/tool", json!({"cmd":"first"}));
        reports
            .observe(&rt, &fake, &result(&text, None, false))
            .await;
        let first = call("first", EXEC_COMMAND_ID, json!({"cmd":"a"}));
        reports
            .observe(&rt, &first, &result("", Some(1), true))
            .await;
        let second = call("second", EXEC_COMMAND_ID, json!({"cmd":"b"}));
        reports
            .observe(&rt, &second, &result("", Some(2), false))
            .await;
        for (id, chars) in [(1, ""), (2, "input"), (3, "")] {
            let poll = call(
                &format!("poll-{id}"),
                WRITE_STDIN_ID,
                json!({"session_id":id,"chars":chars}),
            );
            reports
                .observe(&rt, &poll, &result(&text, None, false))
                .await;
        }
        assert!(reports.issue().is_none());
        assert!(reports.pending.is_empty());
    }
}
