use super::*;
use orchestral_runtime::{tools::workspace_exec_command_descriptor, CommandVerification};

#[derive(Clone, Copy, PartialEq)]
enum Review {
    Reject,
    Malformed,
    Interrupted,
    TimedOut,
    NoSteps,
    MissingUsage,
    Allow,
    Truncated,
}

struct VerificationModel {
    review: Review,
}

#[async_trait]
impl ModelBackend for VerificationModel {
    fn descriptor(&self) -> ModelDescriptor {
        let mut descriptor = ScriptedModel.descriptor();
        descriptor.capabilities.tool_calls = true;
        descriptor
    }

    async fn start(
        &self,
        request: ModelRequest,
        _: CancellationToken,
    ) -> Result<ModelStream, ModelError> {
        let call_id = ModelToolCallId::new("check");
        let mut output_tokens = 4;
        if self.review == Review::Truncated {
            // The review cannot exceed the original request's smaller reservation.
            assert_eq!(request.max_output_tokens, Some(1024));
        }
        let mut events = if request.messages.iter().any(|m| m.role == ModelRole::Tool) {
            let report = match self.review {
                Review::Allow | Review::Truncated => "failed.",
                _ => "passed.",
            };
            vec![
                ModelEvent::TextDelta {
                    delta: "Tests ".into(),
                },
                ModelEvent::TextDelta {
                    delta: report.into(),
                },
                ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                },
            ]
        } else if request.tools.is_empty() {
            assert_eq!(request.messages.len(), 2);
            let (cap, verdict, reason) = match self.review {
                Review::Reject => (2048, "REJECT", ModelFinishReason::Stop),
                Review::Malformed => (2048, "ALLOW private text", ModelFinishReason::Stop),
                Review::Interrupted | Review::TimedOut => (2048, "ALLOW", ModelFinishReason::Stop),
                Review::NoSteps => panic!("review exceeded the model step limit"),
                Review::MissingUsage => (64 - 2 * 4, "ALLOW", ModelFinishReason::Stop),
                Review::Allow => {
                    output_tokens = 900;
                    (2048, "ALLOW", ModelFinishReason::Stop)
                }
                Review::Truncated => {
                    output_tokens = 1024;
                    (1024, "ALLOW", ModelFinishReason::Length)
                }
            };
            assert_eq!(request.max_output_tokens, Some(cap));
            vec![
                ModelEvent::ReasoningSummaryDelta {
                    delta: "private verdict".into(),
                },
                ModelEvent::TextDelta {
                    delta: verdict.into(),
                },
                ModelEvent::Finish { reason },
            ]
        } else {
            vec![
                ModelEvent::ToolCallStart {
                    call_id: call_id.clone(),
                    name: "exec_command".into(),
                    extensions: Default::default(),
                },
                ModelEvent::ToolCallArgumentsDelta {
                    call_id: call_id.clone(),
                    delta: json!({"cmd":"cargo test"}).to_string(),
                },
                ModelEvent::ToolCallEnd { call_id },
                ModelEvent::Finish {
                    reason: ModelFinishReason::ToolCalls,
                },
            ]
        };
        if self.review != Review::MissingUsage || !request.tools.is_empty() {
            events.insert(
                events.len() - 1,
                ModelEvent::Usage {
                    usage: ModelUsage {
                        input_tokens: Some(11),
                        output_tokens: Some(output_tokens),
                    },
                },
            );
        }
        let hang = self.review == Review::TimedOut && request.tools.is_empty();
        if hang || (self.review == Review::Interrupted && request.tools.is_empty()) {
            // An ALLOW token without the terminal event is not a verdict.
            assert!(matches!(events.pop(), Some(ModelEvent::Finish { .. })));
        }
        Ok(
            stream::iter(events.into_iter().enumerate().map(move |(i, payload)| {
                Ok(ModelStreamEvent {
                    request_id: request.request_id.clone(),
                    event_id: ModelEventId::new(format!("check-{i}")),
                    sequence: i as u64 + 1,
                    payload,
                })
            }))
            .chain(stream::pending().take(usize::from(hang)))
            .boxed(),
        )
    }
}

#[tokio::test(start_paused = true)]
async fn explicit_verification_withholds_unverified_stream_and_commits_only_success() {
    let empty = "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n";
    let passed = "running 1 test\ntest selected ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n";
    use Review::{
        Allow, Interrupted, Malformed, MissingUsage, NoSteps, Reject, TimedOut, Truncated,
    };
    for (explicit, exit, stdout, review, expected_issue, calls) in [
        (true, 7, "", Reject, Some("verification_failed:"), 2),
        (false, 7, "", Reject, Some("verification_failed:"), 3),
        (false, 7, "", Malformed, Some("verification_failed:"), 3),
        (false, 7, "", TimedOut, Some("verification_failed:"), 3),
        (false, 7, "", Interrupted, Some("verification_failed:"), 3),
        (false, 7, "", NoSteps, Some("verification_failed:"), 2),
        (false, 7, "", Allow, None, 3),
        (false, 7, "", Truncated, Some("verification_failed:"), 3),
        (true, 0, empty, Reject, Some("verification_empty:"), 2),
        (true, 0, passed, Reject, None, 2),
        (false, 0, empty, Reject, Some("verification_empty:"), 3),
        (
            false,
            0,
            empty,
            MissingUsage,
            Some("model_usage_missing"),
            3,
        ),
        (false, 0, passed, Reject, None, 2),
    ] {
        // Use the real command contract and effect journal without launching a shell.
        let descriptor = workspace_exec_command_descriptor(ToolRestriction {
            bounds: ToolPolicyBounds {
                approval: ApprovalPolicy::NotRequired,
                ..Default::default()
            },
        });
        let bounds = descriptor.restriction.bounds.clone();
        let verifier = HostApprovalVerifier::new(
            b"0123456789abcdef0123456789abcdef",
            InMemoryApprovalCapabilityStore::default(),
        )
        .unwrap();
        let runtime = Arc::new(
            GuardedToolRuntime::new(
                HostToolPolicy {
                    bounds: bounds.clone(),
                },
                verifier,
            )
            .unwrap(),
        );
        let tool = Arc::new(ScriptedOutcomeTool {
            calls: AtomicUsize::new(0),
            delay_ms: 0,
            outcome: ToolOutcome::Completed {
                output: json!({
                    "alive":false, "exit_code":exit, "stdout":stdout, "stderr":"",
                    "wall_time_seconds":0.01, "truncated":false,
                    "dropped_bytes":0, "sandbox_backend":"fixture"
                })
                .into(),
            },
        });
        runtime.register(descriptor, tool.clone()).unwrap();
        let mut config = GenericAgentConfig::new("verified-provider", "verified-agent");
        config.verification = explicit.then(|| CommandVerification {
            command: "cargo test".into(),
            workdir: std::env::current_dir().unwrap().display().to_string(),
            allow_default_workdir: true,
        });
        if review == Truncated {
            config.reserved_output_tokens = 1024;
        }
        if review == NoSteps {
            config.continuation.max_model_steps = Some(2);
        }
        let omit_review_usage = review == MissingUsage;
        let sessions = Arc::new(InMemoryAgentSessionJournalStore::default());
        let session = AgentSessionId::new("verified-session");
        let provider = InternalGenericAgentProvider::new_with_tools_and_session_journal(
            Arc::new(VerificationModel { review }),
            config,
            runtime,
            RunToolGrant { bounds },
            sessions.clone(),
            Arc::new(JsonSizeTokenMeter::default()),
        )
        .unwrap();
        let mut run = AgentRunEnvelope::new(
            AGENT_PROTOCOL_V1,
            session.clone(),
            RunId::new("verified-run"),
            vec![Content::text("Run the checks")],
        )
        .unwrap();
        if omit_review_usage {
            run.spec.limits.max_output_tokens = Some(64);
            run = AgentRunEnvelope::seal(run.spec).unwrap();
        }
        let request = AgentStartRequest::new(
            run,
            ProviderBindingRef::new("verified-binding"),
            &provider.describe(),
        )
        .unwrap();
        let mut stream = provider.start(request).await.unwrap().stream;
        let (text, expected_output) = match review {
            Allow => ("Tests failed.", 8 + 900),
            Truncated => ("Tests failed.", 8 + 1024),
            _ => ("Tests passed.", calls * 4),
        };
        let reply = Content::text(text);
        let mut outputs = Vec::new();
        loop {
            let item = tokio::time::timeout(std::time::Duration::from_secs(20), stream.next())
                .await
                .expect("provider timed out")
                .expect("missing terminal event")
                .unwrap();
            match item {
                AgentProviderStreamItem::Telemetry(event) => {
                    assert!(orchestral_core::agent_protocol::wire::ReasoningSummaryDelta::from_telemetry(&event.payload).is_none());
                    assert!(
                        expected_issue.is_none()
                            || !matches!(event.payload, AgentTelemetry::OutputDelta { .. }),
                        "unverified draft escaped in telemetry"
                    );
                }
                AgentProviderStreamItem::Event(event) => match event.payload {
                    AgentEvent::OutputCommitted { content, .. } => outputs.push(content),
                    AgentEvent::RunFailed { failure } if omit_review_usage => {
                        assert_eq!(failure.code, "model_usage_missing");
                        assert!(outputs.is_empty());
                        let records = sessions.load_session(&session).await.unwrap();
                        assert!(!records.iter().any(|record| matches!(
                            record.payload,
                            AgentSessionEvent::RunOutputCommitted { .. }
                        )));
                        assert!(records.iter().any(|record| matches!(
                            &record.payload,
                            AgentSessionEvent::RunOutputUnverified { issue, message, .. }
                                if issue.contains("model_usage_missing")
                                && message == &ModelMessage::text(ModelRole::Assistant, "Tests passed.")
                        )));
                        break;
                    }
                    AgentEvent::RunIncomplete {
                        reason: IncompleteReason::ProviderEnded { reason },
                        partial_delivery: Some(partial),
                    } => {
                        assert!(!omit_review_usage);
                        assert!(reason.starts_with(expected_issue.unwrap()), "{reason}");
                        assert_eq!(
                            reason.contains("No model steps remained"),
                            review == NoSteps
                        );
                        let cause = match review {
                            Reject if !explicit => Some("Draft review rejected the reply."),
                            Malformed => Some("Draft review returned an invalid verdict."),
                            TimedOut => Some("Draft review timed out."),
                            Interrupted => Some("Draft review stream was interrupted."),
                            Truncated => Some("Draft review reached the output limit."),
                            _ => None,
                        };
                        if let Some(cause) = cause {
                            assert!(reason.ends_with(cause), "{reason}");
                        } else {
                            assert!(!reason.contains("Draft review"));
                        }
                        assert!(!reason.contains("private"));
                        let records = sessions.load_session(&session).await.unwrap();
                        assert!(records.iter().any(|record| matches!(
                            &record.payload,
                            AgentSessionEvent::RunOutputUnverified { issue, .. } if *issue == reason
                        )));
                        assert!(outputs.is_empty());
                        let usage = partial.usage.unwrap();
                        assert_eq!(usage.input_tokens, Some(calls * 11));
                        assert_eq!(usage.output_tokens, Some(expected_output));
                        assert_eq!(partial.response, Some(reply));
                        assert_eq!(partial.unresolved_issues, [reason]);
                        break;
                    }
                    AgentEvent::DeliveryCommitted { delivery } => {
                        assert!(expected_issue.is_none());
                        let usage = delivery.usage.unwrap();
                        assert_eq!(usage.input_tokens, Some(calls * 11));
                        assert_eq!(usage.output_tokens, Some(expected_output));
                        assert_eq!(delivery.final_response, reply);
                        assert_eq!(outputs, [vec![reply]]);
                        break;
                    }
                    AgentEvent::RunStarted => {}
                    other => panic!("unexpected event: {other:?}"),
                },
                _ => {}
            }
        }
        assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    }
}
