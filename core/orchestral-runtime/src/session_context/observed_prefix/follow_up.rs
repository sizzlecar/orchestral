//! A second Run with tool exchanges from a completed Run. Count full-input
//! measurements independently of wall time. No network, provider or disk.
use super::*;
use orchestral_core::agent_session::InMemoryAgentSessionJournalStore;
use orchestral_core::model_protocol::{ModelToolCallId, ModelUsage};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

#[derive(Default)]
struct CountingMeter {
    estimates: AtomicUsize,
    bounds: AtomicUsize,
}

fn size(messages: &[ModelMessage], tools: &[ModelToolDefinition]) -> u64 {
    serde_json::to_vec(&(messages, tools)).unwrap().len() as u64
}

impl ModelTokenMeter for CountingMeter {
    fn supports_observed_prefix_estimation(&self) -> bool {
        true
    }
    fn meter_descriptor(&self) -> ModelTokenMeterDescriptor {
        ModelTokenMeterDescriptor {
            strategy: "fixture/serialized-input".into(),
            version: "1".into(),
            accounting: ModelTokenAccounting::ConservativeUpperBound,
            config_digest: Digest::sha256("serialized-input"),
        }
    }
    fn count_request_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<u64, ModelError> {
        self.bounds.fetch_add(1, Ordering::Relaxed);
        Ok(size(messages, tools))
    }
    fn estimate_context_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<ModelContextEstimate, ModelError> {
        self.estimates.fetch_add(1, Ordering::Relaxed);
        Ok(ModelContextEstimate {
            tokens: size(messages, tools).div_ceil(3),
            accounting: ModelTokenAccounting::Estimated,
        })
    }
}

struct FollowUp {
    engine: AgentSessionContextEngine,
    meter: Arc<CountingMeter>,
    previous: ObservedPrefixAnchor,
    expected: Vec<ModelMessage>,
    through: u64,
}

impl FollowUp {
    async fn new(count: usize) -> Self {
        let meter = Arc::new(CountingMeter::default());
        let engine = AgentSessionContextEngine::new(
            Arc::new(InMemoryAgentSessionJournalStore::default()),
            meter.clone(),
        );
        let mut expected = vec![ModelMessage::text(ModelRole::User, "inspect")];
        let mut events = vec![AgentSessionEvent::RunInputCommitted {
            message: expected[0].clone(),
        }];
        for index in 0..count {
            let call_id = ModelToolCallId::new(format!("call-{index}"));
            let assistant = ModelMessage {
                role: ModelRole::Assistant,
                content: vec![ModelContent::ToolCall {
                    call_id: call_id.clone(),
                    name: "inspect".into(),
                    arguments: serde_json::json!({"index":index}),
                    extensions: Default::default(),
                }],
            };
            let tool = ModelMessage {
                role: ModelRole::Tool,
                content: vec![ModelContent::ToolResult {
                    call_id,
                    result: serde_json::json!({"text":"x".repeat(115_000/count)}),
                    is_error: false,
                }],
            };
            expected.extend([assistant.clone(), tool.clone()]);
            events.push(AgentSessionEvent::ToolExchangeCommitted {
                request_id: ModelRequestId::new(format!("request-{index}")),
                assistant,
                tool,
                retained_artifacts: vec![],
                usage: None,
            });
        }
        let previous = ObservedPrefixAnchor {
            run_id: RunId::new("previous"),
            config_digest: Digest::sha256("scope"),
            source_request_id: ModelRequestId::new("final"),
            input: engine
                .planning_trace(&expected, &[], None)
                .unwrap()
                .unwrap()
                .input,
            observed_input_tokens: 22_000,
        };
        let done = ModelMessage::text(ModelRole::Assistant, "inspected");
        let next = ModelMessage::text(ModelRole::User, "apply changes");
        expected.extend([done.clone(), next.clone()]);
        events.push(AgentSessionEvent::RunOutputCommitted {
            request_id: previous.source_request_id.clone(),
            message: done,
            usage: Some(ModelUsage {
                input_tokens: Some(previous.observed_input_tokens),
                output_tokens: Some(100),
            }),
        });
        events.push(AgentSessionEvent::RunInputCommitted { message: next });
        let through = events.len() as u64;
        for (i, payload) in events.into_iter().enumerate() {
            engine
                .journal
                .append(AgentSessionEventDraft {
                    event_id: AgentSessionEventId::new(format!("event-{i}")),
                    run_id: if i as u64 + 1 == through {
                        RunId::new("current")
                    } else {
                        previous.run_id.clone()
                    },
                    session_id: AgentSessionId::new("follow-up"),
                    payload,
                })
                .await
                .unwrap();
        }
        Self {
            engine,
            meter,
            previous,
            expected,
            through,
        }
    }

    fn request(&self) -> SessionContextRequest {
        SessionContextRequest {
            session_id: AgentSessionId::new("follow-up"),
            current_run_id: RunId::new("current"),
            through_session_seq: None,
            system_message: None,
            tools: vec![],
            history_limit: 128,
            max_context_tokens: 131_072,
            reserved_output_tokens: 4096,
            config_digest: self.previous.config_digest.clone(),
            allowed_skill_digests: BTreeMap::new(),
        }
    }

    fn check_full(&self, projection: &SessionContextProjection) {
        assert_eq!(projection.messages, self.expected);
        let bytes = size(&self.expected, &[]);
        assert_eq!(projection.used_input_tokens, bytes);
        assert_eq!(
            projection.context_estimate.as_ref().unwrap().tokens,
            bytes.div_ceil(3)
        );
        assert_eq!(projection.input_budget_tokens, 126_976);
        assert_eq!(projection.config_digest, self.previous.config_digest);
        assert_eq!(projection.through_session_seq, self.through);
        assert!(projection.deferred_ranges.is_empty());
        assert_eq!(
            projection.included_ranges,
            (1..=self.through).map(single_range).collect::<Vec<_>>()
        );
    }

    fn take_counts(&self) -> (usize, usize) {
        (
            self.meter.estimates.swap(0, Ordering::Relaxed),
            self.meter.bounds.swap(0, Ordering::Relaxed),
        )
    }
}

#[tokio::test]
async fn verified_full_history_avoids_metering_each_intermediate_subset() {
    let case = FollowUp::new(20).await;
    let lookup = |_: &AgentSessionRecord| Some(case.previous.clone());
    for (source, cursor) in [
        (
            HistorySource::Previous {
                lookup: &lookup,
                cached: &|_| true,
            },
            None,
        ),
        (HistorySource::RecordedFull, Some(case.through)),
    ] {
        let mut request = case.request();
        request.through_session_seq = cursor;
        case.take_counts();
        let projection = case
            .engine
            .project_with_history(request, ContextTokenPolicy::Planning, source)
            .await
            .unwrap();
        case.check_full(&projection);
        let (estimates, bounds) = case.take_counts();
        assert_eq!(bounds, 1);
        assert!(
            estimates <= 3,
            "expected only pinned, latest user and full input measurements, got {estimates}"
        );
    }
}

#[tokio::test]
async fn previous_notice_is_not_part_of_hot_cold_or_replayed_session_history() {
    let mut case = FollowUp::new(20).await;
    let messages = case.expected[..case.previous.input.messages_len].to_vec();
    let mut prior = SessionContextProjection {
        used_input_tokens: size(&messages, &[]),
        context_estimate: Some(case.meter.estimate_context_input(&messages, &[]).unwrap()),
        planning: case.engine.planning_trace(&messages, &[], None).unwrap(),
        messages,
        included_ranges: vec![],
        deferred_ranges: vec![],
        input_budget_tokens: 126_976,
        through_session_seq: case.through - 2,
        config_digest: case.previous.config_digest.clone(),
    };
    case.engine
        .try_append_notice(&mut prior, &[], 100_000, "last chance");
    case.previous.input = prior.planning.unwrap().input;
    assert!(case.previous.input.before_notice_tokens.is_some());
    let lookup = |_: &AgentSessionRecord| Some(case.previous.clone());
    for (source, cursor) in [
        (
            HistorySource::Previous {
                lookup: &lookup,
                cached: &|_| true,
            },
            None,
        ),
        (
            HistorySource::Previous {
                lookup: &lookup,
                cached: &|_| false,
            },
            None,
        ),
        (HistorySource::RecordedFull, Some(case.through)),
    ] {
        let mut request = case.request();
        request.through_session_seq = cursor;
        let projection = case
            .engine
            .project_with_history(request, ContextTokenPolicy::Planning, source)
            .await
            .unwrap();
        case.check_full(&projection);
    }
}

#[tokio::test]
async fn unavailable_history_proof_preserves_normal_selection_and_budget() {
    for change in [
        "missing",
        "changed",
        "hard",
        "limit",
        "allowance",
        "capacity",
    ] {
        let mut case = FollowUp::new(20).await;
        if change == "capacity" {
            // Keep the prior signature intact and its observed share affordable,
            // but make the assembled request exceed the full planning budget.
            case.engine = case.engine.with_trailing_system(Some("x".repeat(300_000)));
        }
        let policy = if change == "hard" {
            ContextTokenPolicy::UpperBound
        } else {
            ContextTokenPolicy::Planning
        };
        let request = || {
            let mut request = case.request();
            match change {
                "changed" => {
                    request.system_message =
                        Some(ModelMessage::text(ModelRole::System, "new scope"))
                }
                "limit" => request.history_limit = 10,
                "allowance" => request.max_context_tokens = 65_536,
                _ => {}
            }
            request
        };
        let ordinary = case
            .engine
            .project_with_policy(request(), policy)
            .await
            .unwrap();
        let lookup = |_: &AgentSessionRecord| (change != "missing").then(|| case.previous.clone());
        let actual = case
            .engine
            .project_with_history(
                request(),
                policy,
                HistorySource::Previous {
                    lookup: &lookup,
                    cached: &|_| true,
                },
            )
            .await
            .unwrap();
        assert!(!ordinary.deferred_ranges.is_empty(), "{change}");
        assert_eq!(actual.messages, ordinary.messages, "{change}");
        assert_eq!(actual.included_ranges, ordinary.included_ranges);
        assert_eq!(actual.deferred_ranges, ordinary.deferred_ranges);
        assert_eq!(actual.context_estimate, ordinary.context_estimate);
        assert_eq!(actual.used_input_tokens, ordinary.used_input_tokens);
        assert_eq!(actual.input_budget_tokens, ordinary.input_budget_tokens);
    }
}

#[tokio::test]
#[ignore = "local follow-up projection timings, no network or model requests"]
async fn measure_follow_up_selection() {
    for count in [20, 80] {
        let case = FollowUp::new(count).await;
        let lookup = |_: &AgentSessionRecord| Some(case.previous.clone());
        for valid in [true, false] {
            let missing = |_: &AgentSessionRecord| None;
            let reference = case
                .engine
                .project_with_policy(case.request(), ContextTokenPolicy::Planning)
                .await
                .unwrap();
            assert!(!reference.deferred_ranges.is_empty());
            for iteration in 0..=5 {
                let source = if valid {
                    HistorySource::Previous {
                        lookup: &lookup,
                        cached: &|_| true,
                    }
                } else {
                    HistorySource::Previous {
                        lookup: &missing,
                        cached: &|_| true,
                    }
                };
                case.take_counts();
                let start = Instant::now();
                let projection = case
                    .engine
                    .project_with_history(case.request(), ContextTokenPolicy::Planning, source)
                    .await
                    .unwrap();
                let nanos = start.elapsed().as_nanos();
                let (estimates, bounds) = case.take_counts();
                if valid {
                    case.check_full(&projection);
                } else {
                    assert_eq!(projection.messages, reference.messages);
                }
                let fingerprint = digest(&(
                    &projection.messages,
                    &projection.included_ranges,
                    &projection.deferred_ranges,
                    projection.used_input_tokens,
                    &projection.context_estimate,
                    projection.input_budget_tokens,
                    projection.through_session_seq,
                    &projection.config_digest,
                ))
                .unwrap();
                if iteration != 0 {
                    println!(
                        "FOLLOW_UP {count} {valid} {iteration} {estimates} {bounds} {nanos} {}",
                        fingerprint.as_str()
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn cold_history_only_loads_the_checkpoint_when_selection_would_defer_records() {
    let case = FollowUp::new(20).await;
    let loads = AtomicUsize::new(0);
    let lookup = |_: &AgentSessionRecord| {
        loads.fetch_add(1, Ordering::Relaxed);
        Some(case.previous.clone())
    };
    for fits in [true, false] {
        let mut request = case.request();
        if fits {
            request.max_context_tokens *= 2;
        }
        let result = case
            .engine
            .project_with_history(
                request,
                ContextTokenPolicy::Planning,
                HistorySource::Previous {
                    lookup: &lookup,
                    cached: &|_| false,
                },
            )
            .await
            .unwrap();
        assert_eq!(result.messages, case.expected);
        assert!(result.deferred_ranges.is_empty());
        assert_eq!(loads.swap(0, Ordering::Relaxed), usize::from(!fits));
    }
}

#[tokio::test]
async fn ongoing_turn_tries_the_measured_partial_history_before_pinned_only_overflow() {
    use crate::session_context::tests::{append_input, append_tool_exchange};

    let store = Arc::new(InMemoryAgentSessionJournalStore::default());
    let engine = AgentSessionContextEngine::new(store.clone(), Arc::new(CountingMeter::default()));
    let request = || SessionContextRequest {
        session_id: AgentSessionId::new("session-1"),
        current_run_id: RunId::new("active"),
        through_session_seq: None,
        system_message: None,
        tools: vec![],
        history_limit: 16,
        max_context_tokens: 11_000,
        reserved_output_tokens: 1_000,
        config_digest: Digest::sha256("config"),
        allowed_skill_digests: BTreeMap::new(),
    };
    append_input(&store, 1, "old", "omitted".repeat(2000)).await;
    append_input(&store, 2, "recent", "prior request".into()).await;
    append_input(&store, 3, "active", "continue".into()).await;
    append_tool_exchange(&store, 4, "active", 25_000).await;
    let plan = ContextTokenPolicy::Planning;
    let first = engine.project_with_policy(request(), plan).await.unwrap();
    assert_eq!(first.deferred_ranges, [single_range(1)]);
    let anchor = ObservedPrefixAnchor {
        run_id: request().current_run_id,
        config_digest: request().config_digest,
        source_request_id: ModelRequestId::new("first"),
        input: engine
            .planning_trace(&first.messages, &[], None)
            .unwrap()
            .unwrap()
            .input,
        observed_input_tokens: 4_000,
    };
    let wrapped =
        engine.with_observed_prefix(&anchor.run_id, &anchor.config_digest, Some(&anchor), &[]);
    let previous = PreviousInput {
        anchor,
        included: first.included_ranges,
        committed_steers: Vec::new(),
        budget: first.input_budget_tokens,
        history_limit: request().history_limit,
    };
    append_tool_exchange(&store, 5, "active", 6_000).await;
    let overflow = |result| {
        assert!(matches!(
            result,
            Err(SessionContextError::ContextOverflow { .. })
        ))
    };
    overflow(wrapped.project_with_policy(request(), plan).await);
    let project = |req, policy| {
        wrapped.project_continuing(req, policy, HistorySource::Ordinary, Some(&previous))
    };
    let next = project(request(), plan).await.unwrap();
    assert!(next.messages.starts_with(&first.messages));
    assert_eq!(next.deferred_ranges, first.deferred_ranges);
    assert_eq!(next.included_ranges.last(), Some(&single_range(5)));
    assert_eq!(next.used_input_tokens, size(&next.messages, &[]));
    assert_eq!(
        next.context_estimate.unwrap().tokens,
        4_000 + next.used_input_tokens.div_ceil(3) - first.used_input_tokens.div_ceil(3)
    );

    overflow(project(request(), ContextTokenPolicy::UpperBound).await);
    let mut smaller = request();
    smaller.max_context_tokens -= 100;
    overflow(project(smaller, plan).await);
    let mut changed = request();
    changed.system_message = Some(ModelMessage::text(ModelRole::System, "updated"));
    overflow(project(changed, plan).await);
    append_tool_exchange(&store, 6, "active", 18_000).await;
    overflow(project(request(), plan).await);
}
