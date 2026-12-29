use super::*;
use orchestral_core::agent_session::InMemoryAgentSessionJournalStore;

struct Meter(bool);

impl ModelTokenMeter for Meter {
    fn historical_transport_overhead(
        &self,
        _: &[ModelMessage],
        _: &[ModelToolDefinition],
        outputs: &[(&ModelMessage, u64)],
    ) -> u64 {
        outputs.len() as u64 * 100
    }
    fn supports_observed_prefix_estimation(&self) -> bool {
        self.0
    }
    fn meter_descriptor(&self) -> ModelTokenMeterDescriptor {
        ModelTokenMeterDescriptor {
            strategy: "fixture/full-overhead".to_owned(),
            version: "1".to_owned(),
            accounting: ModelTokenAccounting::ConservativeUpperBound,
            config_digest: Digest::sha256([u8::from(self.0)]),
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
            tokens: 1_000 + messages.len() as u64 * 100 + tools.len() as u64 * 50,
            accounting: ModelTokenAccounting::Estimated,
        })
    }
}

fn new_engine(supported: bool) -> AgentSessionContextEngine {
    AgentSessionContextEngine::new(
        Arc::new(InMemoryAgentSessionJournalStore::default()),
        Arc::new(Meter(supported)),
    )
}

fn tools() -> Vec<ModelToolDefinition> {
    vec![ModelToolDefinition {
        name: "inspect".to_owned(),
        description: "Inspect a record".to_owned(),
        input_schema: serde_json::json!({"type":"object"}),
    }]
}

fn anchor(
    engine: &AgentSessionContextEngine,
    messages: &[ModelMessage],
    tools: &[ModelToolDefinition],
    input_tokens: u64,
) -> ObservedPrefixAnchor {
    ObservedPrefixAnchor {
        run_id: RunId::new("run"),
        config_digest: Digest::sha256("config"),
        source_request_id: ModelRequestId::new("completed-request"),
        input: engine
            .planning_trace(messages, tools, None)
            .unwrap()
            .unwrap()
            .input,
        observed_input_tokens: input_tokens,
    }
}

fn estimate(
    engine: &AgentSessionContextEngine,
    anchor: &ObservedPrefixAnchor,
    messages: &[ModelMessage],
    tools: &[ModelToolDefinition],
) -> u64 {
    engine
        .with_observed_prefix(
            &RunId::new("run"),
            &Digest::sha256("config"),
            Some(anchor),
            &[],
        )
        .context_input_tokens(messages, tools, ContextTokenPolicy::Planning)
        .unwrap()
}

fn append_exchange(messages: &mut Vec<ModelMessage>) {
    messages.push(ModelMessage::text(ModelRole::Assistant, "inspect"));
    messages.push(ModelMessage {
        role: ModelRole::Tool,
        content: vec![ModelContent::ToolResult {
            call_id: orchestral_core::model_protocol::ModelToolCallId::new("call"),
            result: serde_json::json!({"text":"record"}),
            is_error: false,
        }],
    });
}

#[test]
fn historical_transport_is_not_discounted_twice_on_an_observed_prefix() {
    let engine = new_engine(true);
    let tools = tools();
    let mut messages = vec![
        ModelMessage::text(ModelRole::Assistant, "history"),
        ModelMessage::text(ModelRole::User, "continue"),
    ];
    let anchor = anchor(&engine, &messages, &tools, 250);
    let observed = engine.with_observed_prefix(
        &RunId::new("run"),
        &Digest::sha256("config"),
        Some(&anchor),
        &[],
    );
    append_exchange(&mut messages);
    let overhead = |messages: &[ModelMessage]| {
        observed
            .token_meter
            .historical_transport_overhead(messages, &tools, &[(&messages[0], 50)])
    };
    assert_eq!(overhead(&messages), 0);
    messages[0] = ModelMessage::text(ModelRole::Assistant, "another history");
    assert_eq!(overhead(&messages), 100);
}

#[test]
fn optional_notice_does_not_discard_a_larger_observed_input() {
    let engine = new_engine(true);
    let tools = tools();
    let mut messages = vec![ModelMessage::text(ModelRole::User, "review")];
    let first = anchor(&engine, &messages, &tools, 2_000);
    let observed = engine.with_observed_prefix(
        &RunId::new("run"),
        &Digest::sha256("config"),
        Some(&first),
        &[],
    );
    append_exchange(&mut messages);
    let (bound, estimate) = observed
        .measure_selected(&messages, &tools, ContextTokenPolicy::Planning, 4_000)
        .unwrap();
    assert_eq!(estimate.as_ref().unwrap().tokens, 2_200);
    let mut selected = SessionContextProjection {
        messages: messages.clone(),
        included_ranges: vec![],
        deferred_ranges: vec![],
        used_input_tokens: bound,
        context_estimate: estimate,
        planning: None,
        input_budget_tokens: 4_000,
        through_session_seq: 2,
        config_digest: Digest::sha256("config"),
    };
    observed.try_append_notice(&mut selected, &tools, 3_000, "last tool opportunity");
    assert_eq!(selected.context_estimate.unwrap().tokens, 2_200);
    assert_eq!(selected.messages, messages);
}

#[test]
fn optional_notices_keep_calibration_and_expire_before_the_next_exchange() {
    let engine = new_engine(true);
    let tools = tools();
    // The same local estimate can be above or below actual usage.
    for input in [200, 2_000] {
        let mut messages = vec![ModelMessage::text(ModelRole::User, "review")];
        let first = anchor(&engine, &messages, &tools, input);
        append_exchange(&mut messages);
        let observed = engine.with_observed_prefix(
            &RunId::new("run"),
            &Digest::sha256("config"),
            Some(&first),
            &[],
        );
        let (bound, initial) = observed
            .measure_selected(&messages, &tools, ContextTokenPolicy::Planning, 4_000)
            .unwrap();
        let mut selected = SessionContextProjection {
            messages: messages.clone(),
            included_ranges: vec![],
            deferred_ranges: vec![],
            used_input_tokens: bound,
            context_estimate: initial,
            planning: engine
                .planning_trace(&messages, &tools, Some(&first))
                .unwrap(),
            input_budget_tokens: input + 400,
            through_session_seq: 2,
            config_digest: Digest::sha256("config"),
        };
        let snapshot = |p: &SessionContextProjection| {
            (
                p.messages.clone(),
                p.planning.clone(),
                p.context_estimate.clone(),
                p.used_input_tokens,
            )
        };
        let before = snapshot(&selected);
        engine.try_append_notice(&mut selected, &tools, input + 299, "too large");
        assert_eq!(snapshot(&selected), before);
        engine.try_append_notice(&mut selected, &tools, input + 300, "finish");
        assert_eq!(
            selected.context_estimate.as_ref().unwrap().tokens,
            input + 300
        );
        engine.try_append_notice(&mut selected, &tools, 4_000, "recheck");
        assert_eq!(
            selected.context_estimate.as_ref().unwrap().tokens,
            input + 400
        );
        assert_eq!(selected.messages.len(), messages.len() + 2);
        let at_limit = snapshot(&selected);
        engine.try_append_notice(&mut selected, &tools, 4_000, "over capacity");
        assert_eq!(snapshot(&selected), at_limit);
        let trace = selected.planning.unwrap();
        assert_eq!(trace.input.messages_len, messages.len());
        assert_eq!(trace.input.messages_digest, digest(&messages).unwrap());
        assert_eq!(trace.input.raw_estimate_tokens, 1_550);
        let second = ObservedPrefixAnchor {
            input: trace.input,
            observed_input_tokens: input + 450,
            ..first
        };
        // No notice is journaled. Even a shorter suffix removes its old cost once.
        assert_eq!(estimate(&engine, &second, &messages, &tools), input + 250);
        append_exchange(&mut messages);
        assert_eq!(estimate(&engine, &second, &messages, &tools), input + 450);
        messages.push(ModelMessage::text(ModelRole::System, "changed policy"));
        assert_eq!(estimate(&engine, &second, &messages, &tools), 1_650);
    }
}

#[test]
fn three_rounds_use_raw_prior_estimate_without_repeated_calibration() {
    let engine = new_engine(true);
    let tools = tools();
    let mut messages = vec![ModelMessage::text(ModelRole::User, "review")];
    let first = anchor(&engine, &messages, &tools, 200);
    append_exchange(&mut messages);
    assert_eq!(estimate(&engine, &first, &messages, &tools), 400);
    let trace = engine
        .planning_trace(&messages, &tools, Some(&first))
        .unwrap()
        .unwrap();
    assert_eq!(trace.input.raw_estimate_tokens, 1_350);
    let second = ObservedPrefixAnchor {
        input: trace.input,
        observed_input_tokens: 350,
        ..first.clone()
    };
    append_exchange(&mut messages);
    assert_eq!(estimate(&engine, &second, &messages, &tools), 550);
    assert_eq!(
        engine
            .with_observed_prefix(
                &RunId::new("run"),
                &Digest::sha256("config"),
                Some(&second),
                &[]
            )
            .context_input_tokens(&messages, &tools, ContextTokenPolicy::UpperBound)
            .unwrap(),
        20_000
    );
    assert_eq!(
        engine
            .token_meter
            .estimate_context_input(&messages, &tools)
            .unwrap()
            .tokens,
        1_550
    );
}

#[test]
fn changed_scope_prefix_tools_or_new_user_falls_back_to_full_estimate() {
    let engine = new_engine(true);
    let tools = tools();
    let original = vec![ModelMessage::text(ModelRole::User, "review")];
    let first = anchor(&engine, &original, &tools, 200);
    for mutation in 0..6 {
        let mut messages = original.clone();
        append_exchange(&mut messages);
        let mut supplied = first.clone();
        let mut changed_tools = tools.clone();
        match mutation {
            0 => supplied.run_id = RunId::new("other-run"),
            1 => supplied.config_digest = Digest::sha256("other-config"),
            2 => messages[0] = ModelMessage::text(ModelRole::User, "different request"),
            3 => changed_tools[0].description.push_str(" differently"),
            4 => messages.push(ModelMessage::text(ModelRole::User, "steer")),
            _ => messages.push(ModelMessage::text(ModelRole::System, "loaded instruction")),
        }
        let raw = engine
            .token_meter
            .estimate_context_input(&messages, &changed_tools)
            .unwrap()
            .tokens;
        assert_eq!(estimate(&engine, &supplied, &messages, &changed_tools), raw);
    }
    assert_eq!(estimate(&engine, &first, &[], &tools), 1_050);
    let unsupported = new_engine(false);
    assert_eq!(estimate(&unsupported, &first, &original, &tools), 1_150);
}

#[test]
fn only_committed_text_steers_in_order_extend_the_prefix_and_pay_the_whole_delta() {
    let engine = new_engine(true);
    let tools = tools();
    let mut messages = vec![ModelMessage::text(ModelRole::User, "inspect")];
    let first = anchor(&engine, &messages, &tools, 200);
    append_exchange(&mut messages);
    let steers = [
        ModelMessage::text(ModelRole::User, "check compatibility"),
        ModelMessage::text(ModelRole::User, "include the result"),
    ];
    messages.extend_from_slice(&steers);
    let measured = |messages: &[ModelMessage], committed: &[ModelMessage], policy| {
        engine
            .with_observed_prefix(&first.run_id, &first.config_digest, Some(&first), committed)
            .context_input_tokens(messages, &tools, policy)
            .unwrap()
    };
    let plan = ContextTokenPolicy::Planning;
    // Two tool messages and both text instructions are billed at the raw rate.
    assert_eq!(measured(&messages, &steers, plan), 600);
    assert_eq!(
        measured(&messages, &steers, ContextTokenPolicy::UpperBound),
        20_000
    );
    assert_eq!(measured(&messages, &steers[..1], plan), 1_550);
    assert_eq!(measured(&messages[..4], &steers, plan), 1_450);
    messages.swap(3, 4);
    assert_eq!(measured(&messages, &steers, plan), 1_550);
    messages.swap(3, 4);
    messages[0] = ModelMessage::text(ModelRole::User, "different task");
    assert_eq!(measured(&messages, &steers, plan), 1_550);
    messages[0] = ModelMessage::text(ModelRole::User, "inspect");
    messages[4].content.push(ModelContent::Data {
        media_type: "image/png".into(),
        value: serde_json::json!("AA=="),
    });
    assert_eq!(measured(&messages, &messages[3..], plan), 1_550);
}

#[test]
fn typed_historical_summary_extends_a_measured_prefix_but_similar_user_text_does_not() {
    let engine = new_engine(true);
    let tools = tools();
    let mut messages = vec![ModelMessage::text(ModelRole::User, "review")];
    let first = anchor(&engine, &messages, &tools, 200);
    let summary = placement::project_summary(&ModelMessage::text(
        ModelRole::Assistant,
        "completed observation",
    ));
    messages.push(summary.clone());
    assert_eq!(estimate(&engine, &first, &messages, &tools), 300);
    messages[1] = ModelMessage {
        role: ModelRole::User,
        content: summary.content[1..].to_vec(),
    };
    assert_eq!(estimate(&engine, &first, &messages, &tools), 1_250);
}

#[test]
fn non_monotonic_or_overflowing_estimate_cannot_replace_the_hard_bound() {
    let engine = new_engine(true);
    let messages = vec![ModelMessage::text(ModelRole::User, "review")];
    let tools = tools();
    let mut first = anchor(&engine, &messages, &tools, 200);
    first.input.raw_estimate_tokens = 2_000;
    assert_eq!(estimate(&engine, &first, &messages, &tools), 1_150);
    first.input.raw_estimate_tokens = 0;
    first.observed_input_tokens = u64::MAX;
    assert_eq!(estimate(&engine, &first, &messages, &tools), 1_150);
    first.observed_input_tokens = 20_000;
    assert_eq!(estimate(&engine, &first, &messages, &tools), 1_150);
}

#[test]
fn completed_request_after_new_user_can_establish_a_fresh_anchor() {
    let engine = new_engine(true);
    let tools = tools();
    let mut messages = vec![ModelMessage::text(ModelRole::User, "review")];
    let old = anchor(&engine, &messages, &tools, 200);
    messages.push(ModelMessage::text(ModelRole::User, "changed request"));
    assert_eq!(estimate(&engine, &old, &messages, &tools), 1_250);
    let fresh = anchor(&engine, &messages, &tools, 420);
    append_exchange(&mut messages);
    assert_eq!(estimate(&engine, &fresh, &messages, &tools), 620);
}

async fn follow_up(
    input: u64,
    output: u64,
    recorded: bool,
    policy: ContextTokenPolicy,
    change: &str,
) -> SessionContextProjection {
    let engine = new_engine(true);
    let session_id = AgentSessionId::new("long");
    let messages = (0..44)
        .map(|i| ModelMessage::text(ModelRole::User, format!("history {i}")))
        .collect::<Vec<_>>();
    let mut prior = anchor(&engine, &messages, &tools(), input);
    let mut messages = messages;
    if change == "history" {
        messages[0] = ModelMessage::text(ModelRole::User, "replacement");
    }
    let mut payloads = messages
        .into_iter()
        .map(|message| AgentSessionEvent::RunInputCommitted { message })
        .collect::<Vec<_>>();
    payloads.push(AgentSessionEvent::RunOutputCommitted {
        request_id: prior.source_request_id.clone(),
        message: ModelMessage::text(ModelRole::Assistant, "done"),
        usage: Some(orchestral_core::model_protocol::ModelUsage {
            input_tokens: Some(input),
            output_tokens: Some(output),
        }),
    });
    payloads.push(AgentSessionEvent::RunInputCommitted {
        message: ModelMessage::text(ModelRole::User, "next"),
    });
    for (index, payload) in payloads.into_iter().enumerate() {
        engine
            .journal
            .append(AgentSessionEventDraft {
                session_id: session_id.clone(),
                event_id: AgentSessionEventId::new(format!("event-{index}")),
                run_id: if index == 45 {
                    RunId::new("next")
                } else {
                    prior.run_id.clone()
                },
                payload,
            })
            .await
            .unwrap();
    }
    match change {
        "wrong-run" => prior.run_id = RunId::new("other"),
        "wrong-request" => prior.source_request_id = ModelRequestId::new("other"),
        "wrong-usage" => prior.observed_input_tokens += 1,
        _ => {}
    }
    let previous = |_: &AgentSessionRecord| recorded.then(|| prior.clone());
    let source = match change {
        "replay" | "no-cursor" => HistorySource::RecordedFull,
        "partial" => HistorySource::Ordinary,
        _ => HistorySource::Previous {
            lookup: &previous,
            cached: &|_| true,
        },
    };
    engine
        .project_with_history(
            SessionContextRequest {
                session_id,
                current_run_id: RunId::new("next"),
                through_session_seq: matches!(change, "replay" | "partial").then_some(46),
                system_message: (change == "system")
                    .then(|| ModelMessage::text(ModelRole::System, "changed")),
                tools: if change == "tools" { vec![] } else { tools() },
                history_limit: if change == "limit" { 20 } else { 64 },
                max_context_tokens: if change == "capacity" { 5200 } else { 16_384 },
                reserved_output_tokens: 512,
                config_digest: if change == "config" {
                    Digest::sha256("other")
                } else {
                    prior.config_digest.clone()
                },
                allowed_skill_digests: BTreeMap::new(),
            },
            policy,
            source,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn completed_history_fits_with_bound_observation_only() {
    use ContextTokenPolicy::Planning;
    let old = follow_up(3500, 100, false, Planning, "").await;
    assert!(!old.deferred_ranges.is_empty());
    let new = follow_up(3500, 100, true, Planning, "").await;
    assert!(new.deferred_ranges.is_empty(), "{:?}", new.deferred_ranges);
    assert_eq!(new.messages.len(), 46);
    assert_eq!(new.used_input_tokens, 20_000);
    assert_eq!(new.context_estimate.unwrap().tokens, 5650);
    for change in [
        "tools",
        "system",
        "limit",
        "capacity",
        "config",
        "history",
        "wrong-run",
        "wrong-request",
        "wrong-usage",
    ] {
        let fallback = follow_up(3500, 100, true, Planning, change).await;
        assert!(!fallback.deferred_ranges.is_empty(), "{change}");
    }
    for (input, output) in [(0, 100), (3500, 0), (4000, 100), (u64::MAX, 1)] {
        assert!(!follow_up(input, output, true, Planning, "")
            .await
            .deferred_ranges
            .is_empty());
    }
}

#[tokio::test]
async fn replay_reconstructs_full_or_partial_selection_without_prior_store() {
    use ContextTokenPolicy::Planning;
    let live = follow_up(3500, 100, true, Planning, "").await;
    let replay = follow_up(3500, 100, false, Planning, "replay").await;
    assert_eq!(live.messages, replay.messages);
    assert_eq!(live.included_ranges, replay.included_ranges);
    assert_eq!(live.context_estimate, replay.context_estimate);
    let ordinary = follow_up(3500, 100, false, Planning, "").await;
    for change in ["no-cursor", "partial"] {
        let fallback = follow_up(3500, 100, true, Planning, change).await;
        assert_eq!(ordinary.messages, fallback.messages);
        assert_eq!(ordinary.deferred_ranges, fallback.deferred_ranges);
    }
}
