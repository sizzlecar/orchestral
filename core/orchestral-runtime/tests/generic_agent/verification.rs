use super::*;
use orchestral_runtime::{
    generic_agent::EMPTY_TEST_REPORT_NOTICE, tools::workspace_exec_command_descriptor,
};

struct VerificationModel {
    starts: AtomicUsize,
    report: &'static str,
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
        assert!(
            self.starts.fetch_add(1, Ordering::SeqCst) < 2,
            "unexpected extra model request"
        );
        let mut events = if request.messages.iter().any(|m| m.role == ModelRole::Tool) {
            let report = self.report;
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
        events.insert(
            events.len() - 1,
            ModelEvent::Usage {
                usage: ModelUsage {
                    input_tokens: Some(11),
                    output_tokens: Some(4),
                },
            },
        );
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

#[tokio::test(start_paused = true)]
async fn ordinary_delivery_streams_finished_checks_and_withholds_only_unsettled_commands() {
    let empty = "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n";
    let passed = "running 1 test\ntest selected ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n";
    for (exit, stdout, report) in [
        (None, "", "passed."),
        (Some(7), "", "failed."),
        (Some(0), empty, "did not run."),
        (Some(0), passed, "passed."),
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
        let mut output = json!({
            "alive":exit.is_none(), "stdout":stdout, "stderr":"",
            "wall_time_seconds":0.01, "truncated":false,
            "dropped_bytes":0, "sandbox_backend":"fixture"
        });
        if let Some(code) = exit {
            output["exit_code"] = json!(code);
        } else {
            output["session_id"] = json!(42);
        }
        let tool = Arc::new(ScriptedOutcomeTool {
            calls: AtomicUsize::new(0),
            delay_ms: 0,
            outcome: ToolOutcome::Completed {
                output: output.into(),
            },
        });
        runtime.register(descriptor, tool.clone()).unwrap();
        let config = GenericAgentConfig::new("verified-provider", "verified-agent");
        let backend = Arc::new(VerificationModel {
            starts: AtomicUsize::new(0),
            report,
        });
        let sessions = Arc::new(InMemoryAgentSessionJournalStore::default());
        let session = AgentSessionId::new("verified-session");
        let provider = InternalGenericAgentProvider::new_with_tools_and_session_journal(
            backend.clone(),
            config,
            runtime,
            RunToolGrant { bounds },
            sessions.clone(),
            Arc::new(JsonSizeTokenMeter::default()),
        )
        .unwrap();
        let run = AgentRunEnvelope::new(
            AGENT_PROTOCOL_V1,
            session.clone(),
            RunId::new("verified-run"),
            vec![Content::text("Run the checks")],
        )
        .unwrap();
        let request = AgentStartRequest::new(
            run,
            ProviderBindingRef::new("verified-binding"),
            &provider.describe(),
        )
        .unwrap();
        let mut stream = provider.start(request).await.unwrap().stream;
        let reply = Content::text(format!("Tests {report}"));
        let mut deltas = Vec::new();
        let mut outputs = Vec::new();
        loop {
            let item = tokio::time::timeout(std::time::Duration::from_secs(20), stream.next())
                .await
                .expect("provider timed out")
                .expect("missing terminal event")
                .unwrap();
            match item {
                AgentProviderStreamItem::Telemetry(event) => {
                    if let AgentTelemetry::OutputDelta { delta, .. } = event.payload {
                        deltas.push(delta);
                    }
                }
                AgentProviderStreamItem::Event(event) => match event.payload {
                    AgentEvent::OutputCommitted { content, .. } => outputs.push(content),
                    AgentEvent::RunIncomplete {
                        reason: IncompleteReason::ProviderEnded { reason },
                        partial_delivery: Some(partial),
                    } => {
                        assert!(exit.is_none());
                        assert!(reason.starts_with("verification_pending:"), "{reason}");
                        assert!(reason.contains("session_id=42"), "{reason}");
                        let records = sessions.load_session(&session).await.unwrap();
                        assert!(records.iter().any(|record| matches!(
                            &record.payload,
                            AgentSessionEvent::RunOutputUnverified { issue, .. } if *issue == reason
                        )));
                        assert!(outputs.is_empty());
                        let usage = partial.usage.unwrap();
                        assert_eq!(usage.input_tokens, Some(22));
                        assert_eq!(usage.output_tokens, Some(8));
                        assert_eq!(partial.response, Some(reply));
                        assert_eq!(partial.unresolved_issues, [reason]);
                        break;
                    }
                    AgentEvent::DeliveryCommitted { delivery } => {
                        assert!(exit.is_some());
                        if stdout == empty {
                            assert_eq!(delivery.unresolved_issues, [EMPTY_TEST_REPORT_NOTICE]);
                        } else {
                            assert!(delivery.unresolved_issues.is_empty());
                        }
                        let usage = delivery.usage.unwrap();
                        assert_eq!(usage.input_tokens, Some(22));
                        assert_eq!(usage.output_tokens, Some(8));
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
        assert_eq!(backend.starts.load(Ordering::SeqCst), 2);
        if exit.is_none() {
            assert!(deltas.is_empty(), "a pending process must hold the reply");
        } else {
            assert_eq!(deltas, [Content::text("Tests "), Content::text(report)]);
        }
        assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    }
}
