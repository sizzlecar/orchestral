use super::*;
use orchestral_runtime::tools::{
    workspace_exec_command_descriptor, workspace_write_stdin_descriptor,
};
use std::time::Duration;

#[derive(Default)]
struct Commands(Mutex<Vec<String>>);

#[async_trait]
impl GuardedToolExecutor for Commands {
    async fn execute(&self, execution: GuardedToolExecution) -> ToolOutcome {
        let call = execution.invocation;
        self.0
            .lock()
            .unwrap()
            .push(call.call_id.as_str().to_owned());
        let session = match call.call_id.as_str() {
            "launch" | "poll-live" | "sample" => Some(42),
            "launch-other" => Some(43),
            "wait-first" | "wait-live" => {
                tokio::time::sleep(Duration::from_secs(45)).await;
                (call.call_id.as_str() == "wait-live").then_some(42)
            }
            "wait-second" => {
                assert_eq!(call.arguments["yield_time_ms"], 60_000);
                tokio::select! {
                    _ = execution.yield_requested.cancelled() => {},
                    _ = tokio::time::sleep(Duration::from_secs(60)) => {}
                }
                assert!(!execution.cancellation.is_cancelled());
                Some(43)
            }
            _ => None,
        };
        let mut result = json!({
            "alive": session.is_some(), "stdout":"", "stderr":"", "wall_time_seconds":0.01,
            "truncated":false, "dropped_bytes":0, "sandbox_backend":"fixture"
        });
        if let Some(id) = session {
            result["session_id"] = json!(id);
            if call.call_id.as_str() == "sample" {
                result["output_wait_ms"] = json!(0);
            }
        } else {
            result["exit_code"] = json!(0);
        }
        ToolOutcome::Completed {
            output: result.into(),
        }
    }
}

struct CommandBatch {
    batch: Batch,
    requests: Mutex<Vec<ModelRequest>>,
}

#[async_trait]
impl ModelBackend for CommandBatch {
    fn descriptor(&self) -> ModelDescriptor {
        let mut descriptor = ScriptedModel.descriptor();
        descriptor.capabilities.tool_calls = true;
        descriptor.capabilities.parallel_tool_calls = true;
        descriptor
    }

    async fn start(
        &self,
        request: ModelRequest,
        _: CancellationToken,
    ) -> Result<ModelStream, ModelError> {
        let id = request.request_id.clone();
        let mut requests = self.requests.lock().unwrap();
        requests.push(request);
        let mut events = vec![];
        let mut call = |key: &str, name: &str, args: serde_json::Value| {
            let call_id = ModelToolCallId::new(key);
            events.extend([
                ModelEvent::ToolCallStart {
                    call_id: call_id.clone(),
                    name: name.into(),
                    extensions: Default::default(),
                },
                ModelEvent::ToolCallArgumentsDelta {
                    call_id: call_id.clone(),
                    delta: args.to_string(),
                },
                ModelEvent::ToolCallEnd { call_id },
            ]);
        };
        let append = json!({"cmd":"echo done >> log"});
        let background = json!({"kind":"background","return_after_ms":1});
        match requests.len() {
            1 if matches!(self.batch, Batch::TimedPolls { .. }) => {
                call(
                    "launch",
                    "exec_command",
                    json!({"cmd":"build","session":background}),
                );
                call(
                    "launch-other",
                    "exec_command",
                    json!({"cmd":"lint","session":background}),
                );
            }
            2 if matches!(self.batch, Batch::TimedPolls { .. }) => {
                let first = if matches!(self.batch, Batch::TimedPolls { first_exited: true }) {
                    "wait-first"
                } else {
                    "wait-live"
                };
                call(
                    first,
                    "write_stdin",
                    json!({"session_id":42, "yield_time_ms":45000}),
                );
                call(
                    "wait-second",
                    "write_stdin",
                    json!({"session_id":43,"yield_time_ms":60000}),
                );
            }
            1 => {
                if self.batch == Batch::TwoPolls {
                    call(
                        "launch-other",
                        "exec_command",
                        json!({"cmd":"lint","session":background}),
                    );
                }
                let mut launch = json!({"cmd":"build"});
                if self.batch == Batch::Background {
                    launch["session"] = background;
                }
                call("launch", "exec_command", launch);
                if !self.batch.live_poll() {
                    call("append", "exec_command", append);
                }
            }
            2 if self.batch.live_poll() => {
                call(
                    "poll-live",
                    "write_stdin",
                    json!({"session_id":42,"wait_mode":"completion","yield_time_ms":60000}),
                );
                if self.batch == Batch::TwoPolls {
                    call("poll-other", "write_stdin", json!({"session_id":43}));
                } else if self.batch == Batch::VerifySample {
                    call(
                        "sample",
                        "write_stdin",
                        json!({"session_id":42,"wait_mode":"output"}),
                    );
                }
                call("append", "exec_command", append);
            }
            2 => call("poll", "write_stdin", json!({"session_id":42})),
            3 if self.batch.live_poll() => call("poll", "write_stdin", json!({"session_id":42})),
            3 if self.batch.resubmit() => call("resubmit", "exec_command", append),
            _ => {}
        }
        if matches!(self.batch, Batch::TimedPolls { .. }) && requests.len() == 2 {
            for text in ["Running ", "both checks."].into_iter().rev() {
                events.insert(0, ModelEvent::TextDelta { delta: text.into() });
            }
        }
        let reason = if events.is_empty() {
            events.push(ModelEvent::TextDelta {
                delta: "Done".into(),
            });
            ModelFinishReason::Stop
        } else {
            ModelFinishReason::ToolCalls
        };
        events.push(ModelEvent::Usage {
            usage: ModelUsage {
                input_tokens: Some(10),
                output_tokens: Some(4),
            },
        });
        events.push(ModelEvent::Finish { reason });
        Ok(
            stream::iter(events.into_iter().enumerate().map(move |(i, payload)| {
                Ok(ModelStreamEvent {
                    request_id: id.clone(),
                    event_id: ModelEventId::new(format!("batch-{i}")),
                    sequence: i as u64 + 1,
                    payload,
                })
            }))
            .boxed(),
        )
    }
}

#[tokio::test]
async fn live_foreground_command_defers_a_sibling_until_poll_and_resubmission() {
    check_batch(Batch::Foreground).await;
}

#[tokio::test]
async fn explicit_background_launch_leaves_the_sibling_in_the_original_batch() {
    check_batch(Batch::Background).await;
}

#[tokio::test]
async fn host_verification_also_waits_for_the_foreground_exit() {
    check_batch(Batch::VerifyAppend).await;
}

#[tokio::test]
async fn skipped_write_does_not_invalidate_a_running_host_check() {
    check_batch(Batch::VerifyBuild).await;
}

#[tokio::test]
async fn resubmitted_write_invalidates_the_host_check_after_poll() {
    check_batch(Batch::VerifyBuildThenWrite).await;
}

#[tokio::test]
async fn live_completion_poll_skips_the_write_and_preserves_host_verification() {
    check_batch(Batch::VerifyPoll).await;
}

#[tokio::test]
async fn another_session_can_finish_polling_without_releasing_the_write() {
    check_batch(Batch::TwoPolls).await;
}

#[tokio::test]
async fn sampling_more_output_does_not_release_a_pending_exit_or_invalidate_the_check() {
    check_batch(Batch::VerifySample).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Batch {
    Foreground,
    Background,
    VerifyAppend,
    VerifyBuild,
    VerifyBuildThenWrite,
    VerifyPoll,
    VerifySample,
    TwoPolls,
    TimedPolls { first_exited: bool },
}

impl Batch {
    fn live_poll(self) -> bool {
        matches!(self, Self::VerifyPoll | Self::TwoPolls | Self::VerifySample)
    }

    fn resubmit(self) -> bool {
        matches!(
            self,
            Self::Foreground | Self::VerifyAppend | Self::VerifyBuildThenWrite
        )
    }
}

fn fixture(
    batch: Batch,
) -> (
    InternalGenericAgentProvider,
    Arc<Commands>,
    Arc<CommandBatch>,
) {
    let check = match batch {
        Batch::VerifyAppend => Some("echo done >> log"),
        Batch::VerifyBuild
        | Batch::VerifyBuildThenWrite
        | Batch::VerifyPoll
        | Batch::VerifySample => Some("build"),
        _ => None,
    };
    let launch = workspace_exec_command_descriptor(ToolRestriction {
        bounds: ToolPolicyBounds {
            approval: ApprovalPolicy::NotRequired,
            ..Default::default()
        },
    });
    let bounds = launch.restriction.bounds.clone();
    let poll = workspace_write_stdin_descriptor(launch.restriction.clone());
    let commands = Arc::new(Commands::default());
    let runtime =
        recovery_identity_tool_runtime_with_descriptor(bounds.clone(), launch, commands.clone());
    runtime.register(poll, commands.clone()).unwrap();
    let model = Arc::new(CommandBatch {
        batch,
        requests: Mutex::default(),
    });
    let mut config = GenericAgentConfig::new("batch-provider", "batch-agent");
    config.verification = check.map(|command| orchestral_runtime::CommandVerification {
        command: command.into(),
        workdir: std::env::current_dir().unwrap().display().to_string(),
        allow_default_workdir: true,
    });
    let provider = InternalGenericAgentProvider::new_with_tools(
        model.clone(),
        config,
        runtime,
        RunToolGrant { bounds },
    )
    .unwrap();
    (provider, commands, model)
}

#[tokio::test(start_paused = true)]
async fn exit_polls_share_one_window_and_release_progress_but_not_a_pending_draft() {
    check_timed_polls(false).await;
}

#[tokio::test(start_paused = true)]
async fn an_observed_exit_returns_without_waiting_for_an_unrelated_live_terminal() {
    check_timed_polls(true).await;
}

async fn check_timed_polls(first_exited: bool) {
    use orchestral_core::agent_protocol::wire::ToolActivityState;
    let (provider, commands, model) = fixture(Batch::TimedPolls { first_exited });
    let run = AgentRunEnvelope::new(
        AGENT_PROTOCOL_V1,
        AgentSessionId::new("poll-session"),
        RunId::new("poll-run"),
        vec![Content::text("Run both checks")],
    )
    .unwrap();
    let request = AgentStartRequest::new(
        run,
        ProviderBindingRef::new("poll-binding"),
        &provider.describe(),
    )
    .unwrap();
    let start = tokio::time::Instant::now();
    let mut stream = provider.start(request).await.unwrap().stream;
    let mut deltas = vec![];
    let mut waits = vec![];
    loop {
        match stream.next().await.unwrap().unwrap() {
            AgentProviderStreamItem::Telemetry(event) => match event.payload {
                AgentTelemetry::OutputDelta { delta, .. } => deltas.push(delta),
                AgentTelemetry::ToolActivity {
                    tool_name,
                    state: ToolActivityState::Running,
                    ..
                } if tool_name == "write_stdin" => {
                    assert_eq!(deltas, [Content::text("Running both checks.")]);
                }
                AgentTelemetry::ProgressReported { message, .. } => waits.push(message),
                _ => {}
            },
            AgentProviderStreamItem::Event(event) => match event.payload {
                AgentEvent::RunStarted => {}
                AgentEvent::RunIncomplete {
                    reason: IncompleteReason::ProviderEnded { reason },
                    ..
                } => {
                    assert!(reason.starts_with("verification_pending:"), "{reason}");
                    break;
                }
                other => panic!("unexpected event: {other:?}"),
            },
            _ => {}
        }
    }
    // Return a confirmed exit immediately. Otherwise the second poll
    // gets the remaining 15 seconds of the shared 60-second window.
    let expected = if first_exited { 45 } else { 60 };
    assert!(
        (expected..=expected + 1).contains(&start.elapsed().as_secs()),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(deltas, [Content::text("Running both checks.")]);
    let mut expected_waits = vec!["Waiting for terminal #42"];
    if !first_exited {
        expected_waits.push("Waiting for terminal #43");
    }
    assert_eq!(waits, expected_waits);
    let first = if first_exited {
        "wait-first"
    } else {
        "wait-live"
    };
    assert_eq!(
        *commands.0.lock().unwrap(),
        ["launch", "launch-other", first, "wait-second"]
    );
    let requests = model.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    let polls: Vec<_> = requests[2]
        .messages
        .iter()
        .flat_map(|m| &m.content)
        .filter_map(|c| match c {
            ModelContent::ToolResult {
                call_id,
                result,
                is_error: false,
            } if call_id.as_str().starts_with("wait-") => Some(result),
            _ => None,
        })
        .collect();
    assert_eq!(polls.len(), 2);
    if first_exited {
        assert_eq!(polls[0]["exit_code"], 0);
    } else {
        assert_eq!(polls[0]["session_id"], 42);
    }
    assert_eq!(polls[1]["session_id"], 43);
}

async fn check_batch(batch: Batch) {
    let background = batch == Batch::Background;
    let (provider, commands, model) = fixture(batch);
    let controller = Arc::new(
        AgentController::new(Arc::new(provider), ProviderBindingRef::new("batch-binding")).unwrap(),
    );
    let mut spec = AgentRunEnvelope::new(
        AGENT_PROTOCOL_V1,
        AgentSessionId::new("batch-session"),
        RunId::new("batch-run"),
        vec![Content::text("Build and record completion")],
    )
    .unwrap()
    .spec;
    // A skipped write must not consume the last poll's budget.
    spec.limits.max_tool_calls = Some(match batch {
        Batch::TwoPolls => 5,
        Batch::VerifySample => 4,
        _ => 3,
    });
    let execution = controller
        .start(AgentRunEnvelope::seal(spec).unwrap())
        .await
        .unwrap();
    let view = controller
        .wait_for_terminal(&execution.run_id)
        .await
        .unwrap();
    let expected: &[&str] = match batch {
        Batch::TwoPolls => &["launch-other", "launch", "poll-live", "poll-other", "poll"],
        Batch::VerifySample => &["launch", "poll-live", "sample", "poll"],
        Batch::VerifyPoll => &["launch", "poll-live", "poll"],
        Batch::Background => &["launch", "append", "poll"],
        Batch::VerifyBuild => &["launch", "poll"],
        _ => &["launch", "poll", "resubmit"],
    };
    assert_eq!(*commands.0.lock().unwrap(), expected);
    if batch == Batch::VerifyBuildThenWrite {
        assert_eq!(view.state.status(), AgentRunStatus::Incomplete);
        let events = controller.events(&execution.run_id, 0).await.unwrap();
        assert!(events.iter().any(|event| matches!(
            &event.event.payload,
            AgentEvent::RunIncomplete { reason: IncompleteReason::ProviderEnded { reason }, .. }
                if reason.starts_with("verification_stale:")
        )));
    } else {
        assert_eq!(view.state.status(), AgentRunStatus::Delivered);
        assert_eq!(
            view.delivery.unwrap().usage.unwrap().tool_calls,
            Some(expected.len() as u64)
        );
    }
    let requests = model.requests.lock().unwrap();
    let extra_round = batch.resubmit() || batch.live_poll();
    assert_eq!(requests.len(), if extra_round { 4 } else { 3 });
    let results = requests[if batch.live_poll() { 2 } else { 1 }]
        .messages
        .iter()
        .flat_map(|m| &m.content)
        .filter_map(|item| match item {
            ModelContent::ToolResult {
                call_id,
                result,
                is_error,
            } => Some((call_id.as_str(), result, *is_error)),
            _ => None,
        })
        .collect::<Vec<_>>();
    let [prefix @ .., ("append", next, failed)] = results.as_slice() else {
        panic!("missing append receipt: {results:?}");
    };
    let first = match prefix {
        [("launch", first, false)] if !batch.live_poll() => first,
        [.., ("poll-live", first, false)] if batch == Batch::VerifyPoll => first,
        [.., ("poll-live", first, false), ("sample", _, false)] if batch == Batch::VerifySample => {
            first
        }
        [.., ("poll-live", first, false), ("poll-other", other, false)]
            if batch == Batch::TwoPolls =>
        {
            assert_eq!(other["exit_code"], 0);
            first
        }
        _ => panic!("missing live result: {results:?}"),
    };
    assert_eq!(first["alive"], true);
    assert_eq!(first["session_id"], 42);
    assert_eq!(*failed, !background);
    if background {
        assert_eq!(next["exit_code"], 0);
    } else {
        assert_eq!(next["status"], "rejected");
        assert_eq!(next["code"], "batch_interrupted");
    }
}
