use super::*;
use orchestral_runtime::tools::workspace_exec_command_descriptor;
use std::time::Duration;

#[derive(Clone, Copy)]
pub(super) enum Cut {
    Started,
    Observed,
}

struct ReviewModel(AtomicUsize);

#[async_trait]
impl ModelBackend for ReviewModel {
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
        request.validate()?;
        let call_id = ModelToolCallId::new("test");
        let events = match self.0.fetch_add(1, Ordering::SeqCst) {
            0 => vec![
                ModelEvent::ToolCallStart {
                    call_id: call_id.clone(),
                    name: "exec_command".into(),
                    extensions: Default::default(),
                },
                ModelEvent::ToolCallArgumentsDelta {
                    call_id: call_id.clone(),
                    delta: json!({"cmd": "cargo test"}).to_string(),
                },
                ModelEvent::ToolCallEnd { call_id },
                ModelEvent::Finish {
                    reason: ModelFinishReason::ToolCalls,
                },
            ],
            round @ (1 | 2) => {
                // The draft has a mandatory review and only two steps remain.
                assert!(request.tools.is_empty());
                // Even a durable ALLOW receipt must not cause automatic delivery on restart.
                let text = if round == 1 { "No tests ran." } else { "ALLOW" };
                vec![
                    ModelEvent::TextDelta { delta: text.into() },
                    ModelEvent::Finish {
                        reason: ModelFinishReason::Stop,
                    },
                ]
            }
            _ => panic!("recovery repeated a model request"),
        };
        Ok(
            stream::iter(events.into_iter().enumerate().map(move |(i, payload)| {
                Ok(ModelStreamEvent {
                    request_id: request.request_id.clone(),
                    event_id: ModelEventId::new(format!("event-{i}")),
                    sequence: i as u64 + 1,
                    payload,
                })
            }))
            .boxed(),
        )
    }
}

#[tokio::test]
async fn draft_review_recovery_interrupts_open_and_observed_requests_without_replay() {
    for cut in [Cut::Started, Cut::Observed] {
        tokio::time::timeout(Duration::from_secs(5), recover_at(cut))
            .await
            .expect("draft review recovery did not settle");
    }
}

async fn recover_at(cut: Cut) {
    let checkpoints = Arc::new(AckLostAfterModelObservationCheckpointStore {
        review_cut: Some(cut),
        ..Default::default()
    });
    let sessions = Arc::new(InMemoryAgentSessionJournalStore::default());
    let host = Arc::new(InMemoryAgentJournalStore::default());
    let model = Arc::new(ReviewModel(AtomicUsize::new(0)));
    let descriptor = workspace_exec_command_descriptor(ToolRestriction {
        bounds: ToolPolicyBounds {
            approval: ApprovalPolicy::NotRequired,
            ..Default::default()
        },
    });
    let bounds = descriptor.restriction.bounds.clone();
    // Exercise the guarded command and effect journals without spawning a shell.
    let tool = Arc::new(ScriptedOutcomeTool {
        calls: AtomicUsize::new(0),
        delay_ms: 0,
        outcome: ToolOutcome::Completed {
            output: json!({
                "alive":false, "exit_code":0, "stderr":"", "wall_time_seconds":0.01,
                "truncated":false, "dropped_bytes":0, "sandbox_backend":"fixture",
                "stdout":"running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n"
            }).into(),
        },
    });
    let runtime =
        recovery_identity_tool_runtime_with_descriptor(bounds.clone(), descriptor, tool.clone());
    let controller = || {
        let mut config = GenericAgentConfig::new("review-provider", "review-agent");
        config.continuation.max_model_steps = Some(3);
        let provider = InternalGenericAgentProvider::new_with_tools_and_session_journal(
            model.clone(),
            config,
            runtime.clone(),
            RunToolGrant {
                bounds: bounds.clone(),
            },
            sessions.clone(),
            Arc::new(JsonSizeTokenMeter::default()),
        )
        .unwrap()
        .with_checkpoint_store(checkpoints.clone())
        .unwrap();
        Arc::new(
            AgentController::with_journal_store(
                Arc::new(provider),
                ProviderBindingRef::new("review-binding"),
                host.clone(),
            )
            .unwrap(),
        )
    };
    let run = RunId::new("review-run");
    let session = AgentSessionId::new("review-session");
    let first = controller();
    first
        .start(
            AgentRunEnvelope::new(
                AGENT_PROTOCOL_V1,
                session.clone(),
                run.clone(),
                vec![Content::text("Run tests")],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(matches!(first.wait_for_terminal(&run).await,
        Err(AgentControlError::ContinuityUnknown(id)) if id == run));
    drop(first);
    let stored = || checkpoints.load_run(&run).unwrap().unwrap();
    let before = stored();
    let observed = matches!(cut, Cut::Observed);
    assert!(before.records.iter().any(|record| matches!(&record.payload,
        GenericCheckpointEvent::ModelAttemptStarted {round:2, context,..} if context.reserve_review_step
    )));
    assert!(matches!(before.validate().unwrap().phase,
        GenericCheckpointPhase::DraftReview { round: 3, observed: decision, .. } if decision == observed));
    if observed {
        assert!(matches!(
            &before.records.last().unwrap().payload,
            GenericCheckpointEvent::DraftReviewObserved { allowed: true, .. }
        ));
    }
    let attempts = 2 + usize::from(observed);
    assert_eq!(model.0.load(Ordering::SeqCst), attempts);
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    let transcript = sessions.load_session(&session).await.unwrap();
    checkpoints.allow_recovery_writes();
    let replacement = controller();
    replacement.recover(&run).await.unwrap();
    let view = replacement.wait_for_terminal(&run).await.unwrap();
    assert_eq!(view.state.status(), AgentRunStatus::Incomplete);
    let after = stored();
    assert_eq!(
        after.validate().unwrap().phase,
        GenericCheckpointPhase::Terminal
    );
    assert_eq!(after.records.len(), before.records.len() + 1);
    let events = replacement.events(&run, 0).await.unwrap();
    assert!(matches!(
        &events.last().unwrap().event.payload,
        AgentEvent::RunIncomplete {
            reason: IncompleteReason::Interrupted { .. },
            partial_delivery: None,
        }
    ));
    assert!(!events.iter().any(|r| matches!(
        r.event.payload,
        AgentEvent::DeliveryCommitted { .. } | AgentEvent::OutputCommitted { .. }
    )));
    assert_eq!(sessions.load_session(&session).await.unwrap(), transcript);
    assert_eq!(model.0.load(Ordering::SeqCst), attempts);
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
}
