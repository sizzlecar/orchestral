use super::*;

struct ReadBatch(ToolLoopModel);

#[async_trait]
impl ModelBackend for ReadBatch {
    fn descriptor(&self) -> ModelDescriptor {
        self.0.descriptor()
    }

    async fn start(
        &self,
        request: ModelRequest,
        cancellation: CancellationToken,
    ) -> Result<ModelStream, ModelError> {
        if self.0.rounds.load(Ordering::SeqCst) == 0 {
            let second =
                scripted_tool_call(request.request_id.clone(), "second", "next-read", "echo");
            let first = self.0.start(request, cancellation).await?;
            return Ok(Box::pin(first.take(3).chain(second.map(|event| {
                event.map(|mut event| {
                    event.sequence += 3;
                    event
                })
            }))));
        }
        let rejected = request
            .messages
            .iter()
            .flat_map(|m| &m.content)
            .filter_map(|item| match item {
                ModelContent::ToolResult {
                    call_id,
                    result,
                    is_error: true,
                } if result["code"] == "tool_batch_over_budget" => Some(call_id.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>();
        if !rejected.is_empty() {
            assert_eq!(rejected, ["echo-call", "next-read"]);
            assert_eq!(self.0.rounds.fetch_add(1, Ordering::SeqCst), 1);
            let first =
                scripted_tool_call(request.request_id.clone(), "retry1", "retry-left", "echo");
            let second = scripted_tool_call(request.request_id, "retry2", "retry-right", "echo");
            return Ok(Box::pin(first.take(3).chain(second.map(|event| {
                event.map(|mut event| {
                    event.sequence += 3;
                    event
                })
            }))));
        }
        let results = request
            .messages
            .iter()
            .flat_map(|m| &m.content)
            .filter_map(|item| match item {
                ModelContent::ToolResult {
                    call_id,
                    result,
                    is_error: false,
                } => Some((call_id.as_str(), result["result"].as_str().unwrap())),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(results, [("echo-call", "hello"), ("next-read", "continue")]);
        self.0.start(request, cancellation).await
    }
}

#[derive(Default)]
struct Readers {
    overlap: bool,
    unknown: bool,
    second_finished: Notify,
    order: Mutex<Vec<String>>,
}

#[async_trait]
impl GuardedToolExecutor for Readers {
    async fn execute(&self, execution: GuardedToolExecution) -> ToolOutcome {
        let value = execution.invocation.arguments["value"].as_str().unwrap();
        if self.overlap && value == "hello" {
            // No sleep-based timing test. Serial execution cannot release this barrier.
            self.second_finished.notified().await;
        } else if !self.overlap {
            tokio::task::yield_now().await;
        }
        self.order.lock().unwrap().push(value.to_owned());
        if value == "continue" {
            self.second_finished.notify_one();
        }
        if self.unknown && value == "hello" {
            return ToolOutcome::UnknownEffect {
                message: "inconclusive observation".into(),
            };
        }
        ToolOutcome::Completed {
            output: json!({"result": value}).into(),
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Case {
    Parallel,
    Serial,
    FirstUnknown,
    Limited,
    LimitedLastOpportunity,
}

async fn run_batch(concurrency: ToolConcurrency, idempotency: ToolIdempotency, case: Case) {
    let overlap = matches!(case, Case::Parallel | Case::FirstUnknown);
    let journal = Arc::new(InMemoryAgentSessionJournalStore::default());
    let bounds = ToolPolicyBounds {
        approval: ApprovalPolicy::NotRequired,
        max_timeout_ms: Some(2_000),
        max_output_bytes: Some(1_024),
        ..ToolPolicyBounds::default()
    };
    let readers = Arc::new(Readers {
        overlap,
        unknown: case == Case::FirstUnknown,
        ..Default::default()
    });
    let runtime = direct_runtime_with_policy(
        &bounds,
        Arc::new(InMemoryToolEffectJournalStore::default()),
        readers.clone(),
        idempotency,
        concurrency,
    );
    let model = Arc::new(ReadBatch(ToolLoopModel {
        rounds: AtomicUsize::new(0),
    }));
    let provider = Arc::new(
        InternalGenericAgentProvider::new_with_tools_and_session_journal(
            model.clone(),
            GenericAgentConfig::new("internal-provider", "generic-agent"),
            runtime.clone(),
            RunToolGrant { bounds },
            journal.clone(),
            Arc::new(JsonSizeTokenMeter::default()),
        )
        .unwrap(),
    );
    let controller =
        Arc::new(AgentController::new(provider, ProviderBindingRef::new("read-binding")).unwrap());
    let run = AgentRunEnvelope::new(
        AGENT_PROTOCOL_V1,
        AgentSessionId::new("read-session"),
        RunId::new("read-batch"),
        vec![Content::text("read both")],
    )
    .unwrap();
    let mut spec = run.spec;
    if matches!(case, Case::Limited | Case::LimitedLastOpportunity) {
        spec.limits.max_tool_calls = Some(1);
        if case == Case::LimitedLastOpportunity {
            spec.limits.max_model_steps = Some(2);
        }
    }
    let execution = controller
        .start(AgentRunEnvelope::seal(spec).unwrap())
        .await
        .unwrap();
    let view = controller
        .wait_for_terminal(&execution.run_id)
        .await
        .unwrap();
    if matches!(case, Case::Limited | Case::LimitedLastOpportunity) {
        assert_eq!(view.state.status(), AgentRunStatus::Incomplete);
        // Model-step admission reserves the entire minimum before dispatch.
        assert!(readers.order.lock().unwrap().is_empty());
        assert_eq!(
            model.0.rounds.load(Ordering::SeqCst),
            if case == Case::Limited { 2 } else { 1 }
        );
        for name in ["echo-call", "next-read", "retry-left", "retry-right"] {
            let key = orchestral_core::tool_effect::ToolEffectKey::new(
                execution.run_id.clone(),
                ToolCallId::new(name),
            );
            assert!(runtime.inspect_effect(&key).await.unwrap().is_none());
        }
        return;
    }
    if case == Case::FirstUnknown {
        assert_eq!(view.state.status(), AgentRunStatus::Failed);
        assert_eq!(model.0.rounds.load(Ordering::SeqCst), 1);
        let records = journal
            .load_session(&AgentSessionId::new("read-session"))
            .await
            .unwrap();
        let results = records
            .iter()
            .find_map(|r| match &r.payload {
                AgentSessionEvent::ToolExchangeCommitted { tool, .. } => Some(&tool.content),
                _ => None,
            })
            .unwrap();
        assert!(matches!(results.as_slice(),[
            ModelContent::ToolResult { call_id:first, result:a, is_error:true },
            ModelContent::ToolResult { call_id:second, result:b, is_error:false }
        ] if first.as_str()=="echo-call" && a["status"]=="unknown_effect" &&
            second.as_str()=="next-read" && b["result"]=="continue"));
        return;
    }
    assert_eq!(view.state.status(), AgentRunStatus::Delivered);
    assert_eq!(model.0.rounds.load(Ordering::SeqCst), 2);
    let expected = if overlap {
        ["continue", "hello"]
    } else {
        ["hello", "continue"]
    };
    assert_eq!(*readers.order.lock().unwrap(), expected);
    for name in ["echo-call", "next-read"] {
        use orchestral_core::tool_effect::{ToolEffectKey, ToolEffectPhase};
        let key = ToolEffectKey::new(execution.run_id.clone(), ToolCallId::new(name));
        assert!(matches!(
            runtime.inspect_effect(&key).await.unwrap().unwrap().phase,
            ToolEffectPhase::Committed { .. }
        ));
    }
}

#[tokio::test]
async fn independent_readers_complete_in_reverse_and_return_in_model_order() {
    run_batch(
        ToolConcurrency::ParallelSafe,
        ToolIdempotency::Pure,
        Case::Parallel,
    )
    .await;
}

#[tokio::test]
async fn per_run_serial_and_non_pure_siblings_remain_ordered() {
    run_batch(
        ToolConcurrency::PerRunSerial,
        ToolIdempotency::Pure,
        Case::Serial,
    )
    .await;
    run_batch(
        ToolConcurrency::ParallelSafe,
        ToolIdempotency::NonIdempotent,
        Case::Serial,
    )
    .await;
}

#[tokio::test]
async fn uncertain_first_read_preserves_the_already_completed_sibling() {
    run_batch(
        ToolConcurrency::ParallelSafe,
        ToolIdempotency::Pure,
        Case::FirstUnknown,
    )
    .await;
}
#[tokio::test]
async fn a_single_remaining_call_rejects_both_reads_before_dispatch() {
    run_batch(
        ToolConcurrency::ParallelSafe,
        ToolIdempotency::Pure,
        Case::Limited,
    )
    .await;
}

#[tokio::test]
async fn no_correction_when_only_an_answer_step_remains() {
    run_batch(
        ToolConcurrency::ParallelSafe,
        ToolIdempotency::Pure,
        Case::LimitedLastOpportunity,
    )
    .await;
}
