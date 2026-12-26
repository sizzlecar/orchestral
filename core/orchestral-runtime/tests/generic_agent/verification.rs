use super::*;
use orchestral_runtime::{tools::workspace_exec_command_descriptor, CommandVerification};

struct VerificationModel {
    omit_review_usage: bool,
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
        let mut events = if request.messages.iter().any(|m| m.role == ModelRole::Tool) {
            // The same two deltas are correct only in the positive control.
            vec![
                ModelEvent::TextDelta {
                    delta: "Tests ".into(),
                },
                ModelEvent::TextDelta {
                    delta: "passed.".into(),
                },
                ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                },
            ]
        } else if request.tools.is_empty() {
            assert!(request.max_output_tokens.is_some_and(|cap| cap <= 512));
            assert_eq!(request.messages.len(), 2);
            let verdict = if self.omit_review_usage {
                assert_eq!(request.max_output_tokens, Some(64 - 2 * 4));
                "ALLOW"
            } else {
                "REJECT"
            };
            vec![
                ModelEvent::ReasoningSummaryDelta {
                    delta: "private verdict".into(),
                },
                ModelEvent::TextDelta {
                    delta: verdict.into(),
                },
                ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                },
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
        if !self.omit_review_usage || !request.tools.is_empty() {
            events.insert(
                events.len() - 1,
                ModelEvent::Usage {
                    usage: ModelUsage {
                        input_tokens: Some(11),
                        output_tokens: Some(4),
                    },
                },
            );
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
            .boxed(),
        )
    }
}

#[tokio::test]
async fn explicit_verification_withholds_unverified_stream_and_commits_only_success() {
    let empty = "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n";
    let passed = "running 1 test\ntest selected ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n";
    for (explicit, exit, stdout, expected_issue, calls) in [
        (true, 7, "", Some("verification_failed:"), 2),
        (false, 7, "", Some("verification_failed:"), 3),
        (true, 0, empty, Some("verification_empty:"), 2),
        (true, 0, passed, None, 2),
        (false, 0, empty, Some("verification_empty:"), 3),
        (false, 0, empty, Some("model_usage_missing"), 3),
        (false, 0, passed, None, 2),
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
        let omit_review_usage = expected_issue == Some("model_usage_missing");
        let sessions = Arc::new(InMemoryAgentSessionJournalStore::default());
        let session = AgentSessionId::new("verified-session");
        let provider = InternalGenericAgentProvider::new_with_tools_and_session_journal(
            Arc::new(VerificationModel { omit_review_usage }),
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
        let reply = Content::text("Tests passed.");
        let mut outputs = Vec::new();
        loop {
            let item = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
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
                        assert!(outputs.is_empty());
                        let usage = partial.usage.unwrap();
                        assert_eq!(usage.input_tokens, Some(calls * 11));
                        assert_eq!(usage.output_tokens, Some(calls * 4));
                        assert_eq!(partial.response, Some(reply));
                        assert_eq!(partial.unresolved_issues, [reason]);
                        break;
                    }
                    AgentEvent::DeliveryCommitted { delivery } => {
                        assert!(expected_issue.is_none());
                        let usage = delivery.usage.unwrap();
                        assert_eq!(usage.input_tokens, Some(calls * 11));
                        assert_eq!(usage.output_tokens, Some(calls * 4));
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
