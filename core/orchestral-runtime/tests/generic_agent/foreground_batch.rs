use super::*;
use orchestral_runtime::tools::{
    guarded_file_read_descriptor, workspace_exec_command_descriptor,
    workspace_write_stdin_descriptor,
};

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
        if call.call_id.as_str().starts_with("read-") {
            return ToolOutcome::Completed {
                output: json!({"path":call.arguments["path"]}).into(),
            };
        }
        let session = match call.call_id.as_str() {
            "launch" | "poll-live" | "sample" => Some(42),
            "launch-other" | "still-live" => Some(43),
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
            1 => {
                if matches!(self.batch, Batch::TwoPolls | Batch::Mixed("pqA")) {
                    call(
                        "launch-other",
                        "exec_command",
                        json!({"cmd":"lint","session":background}),
                    );
                }
                let mut launch = json!({"cmd":"build"});
                if self.batch == Batch::Background || matches!(self.batch, Batch::Mixed(_)) {
                    launch["session"] = background;
                }
                call("launch", "exec_command", launch);
                if !self.batch.live_poll() {
                    call("append", "exec_command", append);
                }
            }
            2 if matches!(self.batch, Batch::Mixed(_)) => {
                let Batch::Mixed(order) = self.batch else {
                    unreachable!()
                };
                for step in order.chars() {
                    match step {
                        'p' => call(
                            "poll-live",
                            "write_stdin",
                            json!({"session_id":42, "yield_time_ms":1}),
                        ),
                        'q' => call(
                            "still-live",
                            "write_stdin",
                            json!({"session_id":43, "yield_time_ms":1}),
                        ),
                        path => call(
                            &format!("read-{path}"),
                            "file_read",
                            json!({"path":path.to_string(),"limit":1}),
                        ),
                    }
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
    Mixed(&'static str),
}

impl Batch {
    fn live_poll(self) -> bool {
        matches!(
            self,
            Self::VerifyPoll | Self::TwoPolls | Self::VerifySample | Self::Mixed(_)
        )
    }

    fn resubmit(self) -> bool {
        matches!(
            self,
            Self::Foreground | Self::VerifyAppend | Self::VerifyBuildThenWrite
        )
    }
}

async fn check_batch(batch: Batch) {
    let background = batch == Batch::Background;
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
    let mut bounds = launch.restriction.bounds.clone();
    bounds.allowed_effects.insert(EffectScope::FilesystemRead);
    let mut read = guarded_file_read_descriptor(ToolRestriction {
        bounds: bounds.clone(),
    });
    read.output_schema = json!({"type":"object","properties":{"path":{"type":"string"}}});
    let poll = workspace_write_stdin_descriptor(launch.restriction.clone());
    let commands = Arc::new(Commands::default());
    let runtime =
        recovery_identity_tool_runtime_with_descriptor(bounds.clone(), launch, commands.clone());
    runtime.register(poll, commands.clone()).unwrap();
    runtime.register(read, commands.clone()).unwrap();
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
        Batch::Mixed(_) => 6,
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
    if let Batch::Mixed(order) = batch {
        let requests = model.requests.lock().unwrap();
        let results = requests[2]
            .messages
            .iter()
            .flat_map(|m| &m.content)
            .filter_map(|item| match item {
                ModelContent::ToolResult {
                    call_id,
                    result,
                    is_error,
                } if call_id.as_str().starts_with("read-") => {
                    assert!(!is_error, "{order}: {result:?}");
                    assert_eq!(
                        call_id.as_str(),
                        format!("read-{}", result["path"].as_str().unwrap())
                    );
                    Some(call_id.as_str())
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        let expected = order
            .chars()
            .filter(|c| c.is_ascii_uppercase())
            .map(|c| format!("read-{c}"))
            .collect::<Vec<_>>();
        assert_eq!(results, expected);
        let seen = commands.0.lock().unwrap();
        assert_eq!(
            seen.iter()
                .filter(|k| k.starts_with("read-"))
                .collect::<Vec<_>>(),
            expected.iter().collect::<Vec<_>>()
        );
        assert_eq!(
            seen.iter().filter(|id| id.as_str() == "poll-live").count(),
            1
        );
        assert_eq!(
            seen.iter().filter(|id| id.as_str() == "still-live").count(),
            usize::from(order.contains('q'))
        );
        return;
    }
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

#[tokio::test]
async fn pending_polls_do_not_skip_or_duplicate_independent_reads_in_any_position() {
    for order in ["pABC", "ApBC", "ABCp", "pqA"] {
        check_batch(Batch::Mixed(order)).await;
    }
}
