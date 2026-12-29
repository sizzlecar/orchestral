use super::*;
use orchestral_core::model_protocol::ModelContextEstimate;

struct PrefixMeter;

impl ModelTokenMeter for PrefixMeter {
    fn supports_observed_prefix_estimation(&self) -> bool {
        true
    }
    fn meter_descriptor(&self) -> ModelTokenMeterDescriptor {
        ModelTokenMeterDescriptor {
            strategy: "fixture/observed-prefix".to_owned(),
            version: "1".to_owned(),
            accounting: ModelTokenAccounting::ConservativeUpperBound,
            config_digest: Digest::sha256("fixture/observed-prefix/v1"),
        }
    }
    fn count_request_input(
        &self,
        _: &[ModelMessage],
        _: &[ModelToolDefinition],
    ) -> Result<u64, ModelError> {
        Ok(20_000)
    }
    fn estimate_context_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<ModelContextEstimate, ModelError> {
        Ok(ModelContextEstimate {
            tokens: 1_000 + messages.len() as u64 * 100 + tools.len() as u64 * 10,
            accounting: ModelTokenAccounting::Estimated,
        })
    }
}

struct PrefixModel {
    rounds: AtomicUsize,
    requests: Mutex<Vec<ModelRequest>>,
    invalid_usage: bool,
    silent_second: bool,
    notices: bool,
}

#[async_trait]
impl ModelBackend for PrefixModel {
    fn descriptor(&self) -> ModelDescriptor {
        let descriptor = ModelDescriptor {
            backend_id: "fixture-prefix-loop".to_owned(),
            capabilities: ModelCapabilities {
                streaming: true,
                tool_calls: true,
                ..ModelCapabilities::default()
            },
            extensions: Default::default(),
        };
        if self.notices {
            descriptor.with_tool_suppression()
        } else {
            descriptor
        }
    }
    async fn start(
        &self,
        request: ModelRequest,
        _: CancellationToken,
    ) -> Result<ModelStream, ModelError> {
        let round = self.rounds.fetch_add(1, Ordering::SeqCst) + 1;
        let silent = self.silent_second && round == 2;
        let last = if self.silent_second { 4 } else { 3 };
        assert!(round <= last);
        self.requests.lock().unwrap().push(request.clone());
        let mut events = if silent {
            Vec::new()
        } else if round < last {
            let call_id = ModelToolCallId::new(format!("observed-call-{round}"));
            vec![
                ModelEvent::ToolCallStart {
                    call_id: call_id.clone(),
                    name: "echo".to_owned(),
                    extensions: Default::default(),
                },
                ModelEvent::ToolCallArgumentsDelta {
                    call_id: call_id.clone(),
                    delta: format!("{{\"value\":\"record-{round}\"}}"),
                },
                ModelEvent::ToolCallEnd { call_id },
            ]
        } else {
            vec![ModelEvent::TextDelta {
                delta: "review complete".to_owned(),
            }]
        };
        events.push(ModelEvent::Usage {
            usage: ModelUsage {
                input_tokens: Some(200 + round as u64 * 100),
                output_tokens: Some(if self.invalid_usage && round == 2 {
                    101
                } else {
                    7
                }),
            },
        });
        events.push(ModelEvent::Finish {
            reason: if silent {
                ModelFinishReason::Length
            } else if round < last {
                ModelFinishReason::ToolCalls
            } else {
                ModelFinishReason::Stop
            },
        });
        Ok(Box::pin(stream::iter(events.into_iter().enumerate().map(
            move |(index, payload)| {
                Ok(ModelStreamEvent {
                    request_id: request.request_id.clone(),
                    event_id: ModelEventId::new(format!("prefix-{round}-{index}")),
                    sequence: index as u64 + 1,
                    payload,
                })
            },
        ))))
    }
}

#[derive(Clone, Copy)]
enum Cut {
    Started,
    Observed,
    RestoredCorrection,
    Steer,
    ToolExchange,
    Notice,
    InvalidUsage,
    ObservedAfterSilentLimit,
    LastStep,
    ExactUsage,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_prefix_started_crash_closes_incomplete_without_model_or_tool_replay() {
    run_cut(Cut::Started).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_prefix_observed_crash_recovers_old_anchor_then_advances() {
    run_cut(Cut::Observed).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_prefix_replays_a_summary_split_around_a_restored_correction() {
    run_cut(Cut::RestoredCorrection).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_prefix_replays_a_text_steer_committed_during_a_tool() {
    run_cut(Cut::Steer).await;
}

const CORRECTION: &str = "Keep the original format.";
const STEER: &str = "Also check the second record.";

async fn seed_summarized_correction(
    sessions: &Arc<InMemoryAgentSessionJournalStore>,
    session_id: &AgentSessionId,
    run_id: &RunId,
) {
    use orchestral_runtime::{AgentSessionCompactor, DeterministicExtractiveSessionSummarizer};

    let input = |text| AgentSessionEvent::RunInputCommitted {
        message: ModelMessage::text(ModelRole::User, text),
    };
    let answer = AgentSessionEvent::RunOutputCommitted {
        request_id: ModelRequestId::new("prior-response"),
        message: ModelMessage::text(ModelRole::Assistant, "First record checked."),
        usage: None,
    };
    for (index, payload) in [input("Check the records."), input(CORRECTION), answer]
        .into_iter()
        .enumerate()
    {
        sessions
            .append(AgentSessionEventDraft {
                event_id: AgentSessionEventId::new(format!("prior-{index}")),
                session_id: session_id.clone(),
                run_id: RunId::new("prior-run"),
                payload,
            })
            .await
            .unwrap();
    }
    AgentSessionCompactor::new(
        sessions.clone(),
        Arc::new(DeterministicExtractiveSessionSummarizer::new(512).unwrap()),
        SessionCompactionPolicy {
            minimum_source_records: 2,
            keep_recent_records: 1,
        },
    )
    .unwrap()
    .compact_if_needed(session_id, run_id)
    .await
    .unwrap()
    .expect("summary covers both prior inputs");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_prefix_committed_exchange_recovers_without_reexecuting_effect() {
    run_cut(Cut::ToolExchange).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_prefix_ack_lost_over_output_cap_is_rejected_before_effects() {
    run_cut(Cut::InvalidUsage).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_action_after_silent_limit_recovers_only_the_new_action() {
    run_cut(Cut::ObservedAfterSilentLimit).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_action_on_final_step_cannot_run_on_recovery() {
    run_cut(Cut::LastStep).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_action_at_exact_output_limit_cannot_run_on_recovery() {
    run_cut(Cut::ExactUsage).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_prefix_replays_the_notice_and_charges_only_the_current_one() {
    run_cut(Cut::Notice).await;
}

async fn run_cut(cut: Cut) {
    let paused_before_ack = matches!(cut, Cut::Started | Cut::ToolExchange);
    let exhausted = matches!(cut, Cut::LastStep | Cut::ExactUsage);
    let silent_second = matches!(cut, Cut::ObservedAfterSilentLimit);
    let crash_round = if silent_second { 3 } else { 2 };
    let run_id = RunId::new("prefix-recovery-run");
    let session_id = AgentSessionId::new("prefix-recovery-session");
    let pausing = Arc::new(PausingCheckpointStore::at(match cut {
        Cut::ToolExchange => CheckpointCrashCut::ToolExchangeRound(3),
        _ => CheckpointCrashCut::ModelObservationRound(2),
    }));
    let ack_lost = Arc::new(AckLostAfterModelObservationCheckpointStore {
        target_round: Some(crash_round),
        ..Default::default()
    });
    let checkpoints: Arc<dyn GenericAgentCheckpointStore> = if paused_before_ack {
        pausing.clone()
    } else {
        ack_lost.clone()
    };
    let sessions = Arc::new(InMemoryAgentSessionJournalStore::default());
    let host = Arc::new(InMemoryAgentJournalStore::default());
    let effects = Arc::new(InMemoryToolEffectJournalStore::default());
    let bounds = ToolPolicyBounds {
        approval: ApprovalPolicy::NotRequired,
        max_timeout_ms: Some(1_000),
        max_output_bytes: Some(1_024),
        ..Default::default()
    };
    let mut config = GenericAgentConfig::new("internal-provider", "generic-agent");
    config.max_context_tokens = if silent_second || exhausted || matches!(cut, Cut::InvalidUsage) {
        5_000
    } else {
        2_250
    };
    config.reserved_output_tokens = 1_000;
    if matches!(cut, Cut::RestoredCorrection) {
        seed_summarized_correction(&sessions, &session_id, &run_id).await;
        // Admit the restored correction and summary, leaving the answer deferred.
        // The first exchange then makes the uncalibrated estimate exceed capacity.
        config.history_limit = 2;
        config.max_context_tokens = 2_450;
    }
    let first_model = Arc::new(PrefixModel {
        rounds: AtomicUsize::new(0),
        requests: Mutex::new(Vec::new()),
        silent_second,
        invalid_usage: matches!(cut, Cut::InvalidUsage),
        notices: matches!(cut, Cut::Notice),
    });
    let echo = Arc::new(EchoTool {
        calls: AtomicUsize::new(0),
    });
    let yielding = Arc::new(YieldingEcho {
        started: Notify::new(),
        calls: AtomicUsize::new(0),
    });
    let (first_tool, first_calls): (Arc<dyn GuardedToolExecutor>, _) = if matches!(cut, Cut::Steer)
    {
        (yielding.clone(), &yielding.calls)
    } else {
        (echo.clone(), &echo.calls)
    };
    let provider = InternalGenericAgentProvider::new_with_tools_and_session_journal(
        first_model.clone(),
        config.clone(),
        durable_direct_runtime(&bounds, effects.clone(), first_tool),
        RunToolGrant {
            bounds: bounds.clone(),
        },
        sessions.clone(),
        Arc::new(PrefixMeter),
    )
    .unwrap()
    .with_checkpoint_store(checkpoints.clone())
    .unwrap();
    let first = Arc::new(
        AgentController::with_journal_store(
            Arc::new(provider),
            ProviderBindingRef::new("prefix-binding"),
            host.clone(),
        )
        .unwrap(),
    );
    let paused = pausing.paused.notified();
    let mut spec = AgentRunEnvelope::new(
        AGENT_PROTOCOL_V1,
        session_id.clone(),
        run_id.clone(),
        vec![Content::text("Inspect both records and finish")],
    )
    .unwrap()
    .spec;
    spec.limits.max_output_tokens = Some(if matches!(cut, Cut::ExactUsage) {
        14
    } else {
        100
    });
    if matches!(cut, Cut::LastStep) {
        spec.limits.max_model_steps = Some(2);
    } else if matches!(cut, Cut::Notice) {
        spec.limits.max_model_steps = Some(5);
    }
    first
        .start(AgentRunEnvelope::seal(spec).unwrap())
        .await
        .unwrap();
    if matches!(cut, Cut::Steer) {
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            yielding.started.notified(),
        )
        .await
        .unwrap();
        let steer = AgentCommand::Steer {
            content: vec![Content::text(STEER)],
        };
        first
            .command(
                AgentCommandEnvelope::new(CommandId::new("steer"), run_id.clone(), None, steer)
                    .unwrap(),
            )
            .await
            .unwrap();
    }
    if paused_before_ack {
        tokio::time::timeout(std::time::Duration::from_secs(2), paused)
            .await
            .expect("second-round crash boundary reached");
        pausing.release_as_crash();
    }
    let failed = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        first.wait_for_terminal(&run_id),
    )
    .await
    .unwrap();
    assert!(matches!(
        failed,
        Err(AgentControlError::ContinuityUnknown(_))
    ));
    let stored = checkpoints.load_run(&run_id).unwrap().unwrap();
    let round_two = stored
        .records
        .iter()
        .find_map(|record| match &record.payload {
            GenericCheckpointEvent::ModelAttemptStarted {
                round: 2, context, ..
            } => Some(context.clone()),
            _ => None,
        })
        .unwrap();
    let planning = round_two.planning.as_ref().unwrap();
    if silent_second || exhausted || matches!(cut, Cut::InvalidUsage) {
        // Even a full-estimate fallback must fit, so ContextOverflow cannot
        // disguise a missing write-ahead usage validation on recovery.
        assert!(planning.input.raw_estimate_tokens < round_two.input_budget_tokens);
    } else {
        assert!(planning.input.raw_estimate_tokens > round_two.input_budget_tokens);
    }
    assert!(round_two.context_estimate.as_ref().unwrap().tokens < round_two.input_budget_tokens);
    assert_eq!(planning.anchor.as_ref().unwrap().observed_input_tokens, 300);
    if matches!(cut, Cut::RestoredCorrection | Cut::Steer) {
        let requests = first_model.requests.lock().unwrap();
        let messages = &requests[1].messages;
        assert!(messages.starts_with(&requests[0].messages));
        let estimate = round_two.context_estimate.as_ref().unwrap().tokens;
        if matches!(cut, Cut::RestoredCorrection) {
            assert_eq!(estimate, 500);
            assert!(messages.contains(&ModelMessage::text(ModelRole::User, CORRECTION)));
            // Checkpoint validation checks disjointness. Also require that the
            // summary source and the original correction have separate identities.
            let single = |seq| orchestral_core::agent_session::SessionSourceRange {
                first_session_seq: seq,
                last_session_seq: seq,
            };
            assert!(round_two.included_ranges.contains(&single(1)));
            assert!(round_two.included_ranges.contains(&single(2)));
            assert_eq!(round_two.deferred_ranges, [single(3)]);
        } else {
            assert_eq!(estimate, 600);
            assert_eq!(
                messages.last(),
                Some(&ModelMessage::text(ModelRole::User, STEER))
            );
        }
    }
    assert_eq!(
        first_model.requests.lock().unwrap().len(),
        crash_round as usize
    );
    if silent_second {
        let requests = first_model.requests.lock().unwrap();
        assert!(!requests[2].tools.is_empty());
        assert!(serde_json::to_string(&requests[2].messages)
            .unwrap()
            .contains("before producing an answer or action"));
    }
    if matches!(cut, Cut::Notice) {
        let requests = first_model.requests.lock().unwrap();
        let prior = serde_json::to_string(&requests[1].messages).unwrap();
        assert!(prior.contains("At most three more responses"));
        assert_eq!(round_two.context_estimate.as_ref().unwrap().tokens, 600);
    }
    let committed_count = if matches!(cut, Cut::ToolExchange) {
        2
    } else {
        1
    };
    assert_eq!(first_calls.load(Ordering::SeqCst), committed_count);
    let session_before = sessions.load_session(&session_id).await.unwrap();
    assert_eq!(
        session_before
            .iter()
            .filter(|record| matches!(
                record.payload,
                AgentSessionEvent::ToolExchangeCommitted { .. }
            ))
            .count(),
        committed_count
    );
    drop(first);
    pausing.allow_recovery_writes();
    ack_lost.unavailable.store(false, Ordering::SeqCst);
    let model = Arc::new(PrefixModel {
        rounds: AtomicUsize::new(crash_round as usize),
        requests: Mutex::new(Vec::new()),
        silent_second,
        invalid_usage: matches!(cut, Cut::InvalidUsage),
        notices: matches!(cut, Cut::Notice),
    });
    let tool = Arc::new(EchoTool {
        calls: AtomicUsize::new(0),
    });
    let provider = InternalGenericAgentProvider::new_with_tools_and_session_journal(
        model.clone(),
        config,
        durable_direct_runtime(&bounds, effects, tool.clone()),
        RunToolGrant { bounds },
        sessions.clone(),
        Arc::new(PrefixMeter),
    )
    .unwrap()
    .with_checkpoint_store(checkpoints.clone())
    .unwrap();
    let recovered = Arc::new(
        AgentController::with_journal_store(
            Arc::new(provider),
            ProviderBindingRef::new("prefix-binding"),
            host,
        )
        .unwrap(),
    );
    let recovery = recovered.recover(&run_id).await;
    if matches!(cut, Cut::InvalidUsage) {
        assert!(
            recovery.is_err(),
            "over-cap observation cannot authorize recovered effects"
        );
        assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
        assert!(model.requests.lock().unwrap().is_empty());
        assert_eq!(
            session_before,
            sessions.load_session(&session_id).await.unwrap()
        );
        assert!(stored.validate().unwrap().observed_prefix.is_none());
        return;
    }
    recovery.expect("recovery validates original Started cursor and old anchor");
    let view = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        recovered.wait_for_terminal(&run_id),
    )
    .await
    .unwrap()
    .unwrap();
    if exhausted {
        let expected = if matches!(cut, Cut::LastStep) {
            RunLimitKind::ModelSteps
        } else {
            RunLimitKind::OutputTokens
        };
        assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
        assert!(model.requests.lock().unwrap().is_empty());
        assert_eq!(view.state.status(), AgentRunStatus::Incomplete);
        assert!(recovered.events(&run_id, 0).await.unwrap().iter().any(
            |record| matches!(&record.event.payload, AgentEvent::RunIncomplete {
                reason: IncompleteReason::LimitReached { limit }, ..
            } if *limit == expected)
        ));
        checkpoints
            .load_run(&run_id)
            .unwrap()
            .unwrap()
            .validate()
            .unwrap();
        assert_eq!(
            session_before,
            sessions.load_session(&session_id).await.unwrap()
        );
    } else if matches!(cut, Cut::Started) {
        assert_eq!(view.state.status(), AgentRunStatus::Incomplete);
        assert!(model.requests.lock().unwrap().is_empty());
        assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            session_before,
            sessions.load_session(&session_id).await.unwrap()
        );
    } else {
        assert_eq!(view.state.status(), AgentRunStatus::Delivered);
        assert_eq!(model.requests.lock().unwrap().len(), 1);
        assert_eq!(
            tool.calls.load(Ordering::SeqCst),
            usize::from(!paused_before_ack)
        );
        let final_wal = checkpoints.load_run(&run_id).unwrap().unwrap();
        final_wal.validate().unwrap();
        let round_three = final_wal
            .records
            .iter()
            .find_map(|record| match &record.payload {
                GenericCheckpointEvent::ModelAttemptStarted {
                    round: 3, context, ..
                } => Some(context),
                _ => None,
            })
            .unwrap();
        let anchor = round_three.planning.as_ref().unwrap().anchor.as_ref();
        if silent_second {
            // Without trailing system support the temporary instruction
            // changes the leading prefix. Reusing the old estimate is unsafe.
            assert!(anchor.is_none());
            let requests = model.requests.lock().unwrap();
            let messages = serde_json::to_string(&requests[0].messages).unwrap();
            assert!(!messages.contains("before producing an answer or action"));
            assert!(messages.contains("record-1") && messages.contains("record-3"));
        } else {
            assert_eq!(anchor.unwrap().observed_input_tokens, 400);
            assert_eq!(round_three.context_estimate.as_ref().unwrap().tokens, 600);
        }
        if matches!(cut, Cut::Notice) {
            let requests = model.requests.lock().unwrap();
            let current = serde_json::to_string(&requests[0].messages).unwrap();
            assert!(!current.contains("At most three more responses"));
            assert!(current.contains("at most two more responses"));
        }
        let anchored_round = if silent_second { 2 } else { 3 };
        let mut forged = final_wal.clone();
        let record = forged
            .records
            .iter_mut()
            .find(|record| {
                matches!(
                    record.payload,
                    GenericCheckpointEvent::ModelAttemptStarted { round, .. } if round == anchored_round
                )
            })
            .unwrap();
        let mut payload = record.payload.clone();
        if let GenericCheckpointEvent::ModelAttemptStarted { context, .. } = &mut payload {
            context
                .planning
                .as_mut()
                .unwrap()
                .anchor
                .as_mut()
                .unwrap()
                .observed_input_tokens += 1;
        }
        // Re-seal to test semantic provenance, rather than only checksum rejection.
        *record = orchestral_runtime::generic_agent_checkpoint::GenericCheckpointRecord::seal(
            GenericCheckpointDraft {
                event_id: record.event_id.clone(),
                run_id: record.run_id.clone(),
                payload,
            },
            record.checkpoint_seq,
        )
        .unwrap();
        assert!(forged.validate().is_err());
        // The saved old anchor did not change after recovery/new observations.
        assert!(final_wal.records.iter().any(|record| matches!(&record.payload, GenericCheckpointEvent::ModelAttemptStarted { round: 2, context, .. } if context == &round_two)));
        let after = sessions.load_session(&session_id).await.unwrap();
        assert_eq!(&after[..session_before.len()], session_before.as_slice());
        assert_eq!(
            after
                .iter()
                .filter(|record| matches!(
                    record.payload,
                    AgentSessionEvent::ToolExchangeCommitted { .. }
                ))
                .count(),
            2
        );
    }
}
