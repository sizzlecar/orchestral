use super::*;
use orchestral_runtime::tools::{
    workspace_exec_command_descriptor, workspace_write_stdin_descriptor,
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
        let live = call.arguments["cmd"] == "build";
        let mut result = json!({
            "alive": live, "stdout":"", "stderr":"", "wall_time_seconds":0.01,
            "truncated":false, "dropped_bytes":0, "sandbox_backend":"fixture"
        });
        if live {
            result["session_id"] = json!(42);
        } else {
            result["exit_code"] = json!(0);
        }
        ToolOutcome::Completed {
            output: result.into(),
        }
    }
}

struct CommandBatch {
    background: bool,
    resubmit: bool,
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
        match requests.len() {
            1 => {
                let mut launch = json!({"cmd":"build"});
                if self.background {
                    launch["session"] = json!({"kind":"background","return_after_ms":1});
                }
                call("launch", "exec_command", launch);
                call("append", "exec_command", append);
            }
            2 => call("poll", "write_stdin", json!({"session_id":42})),
            3 if self.resubmit => call("resubmit", "exec_command", append),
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Batch {
    Foreground,
    Background,
    VerifyAppend,
    VerifyBuild,
    VerifyBuildThenWrite,
}

async fn check_batch(batch: Batch) {
    let background = batch == Batch::Background;
    let resubmit = !matches!(batch, Batch::Background | Batch::VerifyBuild);
    let check = match batch {
        Batch::VerifyAppend => Some("echo done >> log"),
        Batch::VerifyBuild | Batch::VerifyBuildThenWrite => Some("build"),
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
        background,
        resubmit,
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
    // Only launch, poll, and the single actual append fit in this budget.
    spec.limits.max_tool_calls = Some(3);
    let execution = controller
        .start(AgentRunEnvelope::seal(spec).unwrap())
        .await
        .unwrap();
    let view = controller
        .wait_for_terminal(&execution.run_id)
        .await
        .unwrap();
    let expected: &[&str] = if background {
        &["launch", "append", "poll"]
    } else if resubmit {
        &["launch", "poll", "resubmit"]
    } else {
        &["launch", "poll"]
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
    assert_eq!(requests.len(), if resubmit { 4 } else { 3 });
    let results = requests[1]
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
    let [("launch", first, false), ("append", next, failed)] = results.as_slice() else {
        panic!("missing paired results: {results:?}");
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
