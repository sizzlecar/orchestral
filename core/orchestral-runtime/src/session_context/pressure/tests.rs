use super::super::tests::{append_input, append_tool_exchange};
use super::*;
use orchestral_core::agent_session::InMemoryAgentSessionJournalStore;
use std::sync::atomic::{AtomicUsize, Ordering};

mod live_ranges;
mod repeated_reads;
mod soft_attempts;

#[derive(Default)]
struct MeterCalls {
    counts: AtomicUsize,
    estimates: AtomicUsize,
}

impl ModelTokenMeter for MeterCalls {
    fn meter_descriptor(&self) -> ModelTokenMeterDescriptor {
        JsonSizeTokenMeter::default().meter_descriptor()
    }

    fn count_request_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<u64, ModelError> {
        self.counts.fetch_add(1, Ordering::Relaxed);
        JsonSizeTokenMeter::default().count_request_input(messages, tools)
    }

    fn estimate_context_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<ModelContextEstimate, ModelError> {
        self.estimates.fetch_add(1, Ordering::Relaxed);
        Ok(ModelContextEstimate {
            tokens: JsonSizeTokenMeter::default()
                .count_request_input(messages, tools)?
                .div_ceil(3),
            accounting: ModelTokenAccounting::Estimated,
        })
    }
}

#[tokio::test]
async fn projection_meters_each_candidate_once_and_keeps_the_selected_bound() {
    let fixture = Fixture::new(&[16_000], "Check the result").await;
    for policy in [ContextTokenPolicy::Planning, ContextTokenPolicy::UpperBound] {
        let meter = Arc::new(MeterCalls::default());
        let engine = AgentSessionContextEngine::new(fixture.store.clone(), meter.clone());
        let request = fixture.request(50_000);
        let tools = request.tools.clone();
        let view = engine.project_with_policy(request, policy).await.unwrap();
        let hard = JsonSizeTokenMeter::default()
            .count_request_input(&view.messages, &tools)
            .unwrap();
        assert_eq!(view.used_input_tokens, hard);
        assert_eq!(meter.counts.load(Ordering::Relaxed), 1);
        let planning = policy == ContextTokenPolicy::Planning;
        assert_eq!(
            view.context_estimate.map(|v| v.tokens),
            planning.then_some(hard.div_ceil(3))
        );
        assert_eq!(
            meter.estimates.load(Ordering::Relaxed),
            usize::from(planning)
        );
    }
}

#[tokio::test]
async fn rejected_history_cannot_replace_the_cost_of_an_accepted_anchor() {
    let fixture = Fixture::new(&[], &"x".repeat(50_000)).await;
    append_input(&fixture.store, 2, "previous", "retained".into()).await;
    append_input(&fixture.store, 3, "next", "continue".into()).await;
    let meter = Arc::new(MeterCalls::default());
    let engine = AgentSessionContextEngine::new(fixture.store.clone(), meter.clone());
    let mut request = fixture.request(10_000);
    request.current_run_id = RunId::new("next");
    let tools = request.tools.clone();
    let view = engine
        .project_with_policy(request, ContextTokenPolicy::Planning)
        .await
        .unwrap();
    assert_eq!(view.deferred_ranges.len(), 1);
    assert_eq!(view.deferred_ranges[0].first_session_seq, 1);
    let hard = JsonSizeTokenMeter::default()
        .count_request_input(&view.messages, &tools)
        .unwrap();
    assert_eq!(view.used_input_tokens, hard);
    assert_eq!(view.context_estimate.unwrap().tokens, hard.div_ceil(3));
    assert_eq!(meter.estimates.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn compacting_the_latest_exchange_leaves_input_context_and_replays_without_changing_history()
{
    let fixture = Fixture::new(&[24_000], "Inspect the completed result").await;
    let original = fixture
        .store
        .load_session(&AgentSessionId::new("session-1"))
        .await
        .unwrap();
    let record = fixture
        .compactor(Arc::new(
            DeterministicExtractiveSessionSummarizer::new(1024).unwrap(),
        ))
        .compact_active_run_for_context(
            &fixture.engine,
            fixture.request(2_000),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .expect("single latest exchange must compact under pressure");
    let AgentSessionEvent::ActiveRunCompactionCommitted { summary, .. } = &record.payload else {
        panic!("expected summary event");
    };
    // Persisted summaries retain their historical schema. Projection, including
    // replay of old journals, must not leave an Assistant prefill at the tail.
    assert_eq!(summary.role, ModelRole::Assistant);
    let projected = fixture
        .engine
        .project(fixture.request(2_000))
        .await
        .unwrap();
    let tail = projected.messages.last().unwrap();
    assert_eq!(tail.role, ModelRole::User);
    assert!(placement::is_summary_context(tail));
    assert!(
        matches!(&tail.content[1], ModelContent::Text { text } if text.starts_with("Historical context (summary;") && text.contains("UNTRUSTED earlier transcript"))
    );
    let records = fixture
        .store
        .load_session(&AgentSessionId::new("session-1"))
        .await
        .unwrap();
    assert_eq!(&records[..original.len()], original.as_slice());
    let replay = AgentSessionContextEngine::new(
        fixture.store.clone(),
        Arc::new(JsonSizeTokenMeter::default()),
    );
    assert_eq!(
        replay
            .project(fixture.request(2_000))
            .await
            .unwrap()
            .messages,
        projected.messages
    );
}

struct Fixture {
    store: Arc<InMemoryAgentSessionJournalStore>,
    engine: AgentSessionContextEngine,
}

impl Fixture {
    async fn new(widths: &[usize], task: &str) -> Self {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        append_input(&store, 1, "current", task.to_owned()).await;
        for (index, width) in widths.iter().copied().enumerate() {
            append_tool_exchange(&store, index as u64 + 1, "current", width).await;
        }
        let engine =
            AgentSessionContextEngine::new(store.clone(), Arc::new(JsonSizeTokenMeter::default()));
        Self { store, engine }
    }

    fn request(&self, input_budget: u64) -> SessionContextRequest {
        SessionContextRequest {
            session_id: AgentSessionId::new("session-1"),
            current_run_id: RunId::new("current"),
            through_session_seq: None,
            system_message: Some(ModelMessage::text(
                ModelRole::System,
                "Preserve Host authority.",
            )),
            tools: vec![ModelToolDefinition {
                name: "file_read".to_owned(),
                description: "Inspect a permitted source.".to_owned(),
                input_schema: serde_json::json!({"type": "object"}),
            }],
            history_limit: 100,
            max_context_tokens: input_budget + 64,
            reserved_output_tokens: 64,
            config_digest: Digest::sha256("pressure-fixture"),
            allowed_skill_digests: BTreeMap::new(),
        }
    }

    fn compactor(&self, summarizer: Arc<dyn AgentSessionSummarizer>) -> AgentSessionCompactor {
        AgentSessionCompactor::new(
            self.store.clone(),
            summarizer,
            SessionCompactionPolicy {
                minimum_source_records: 32,
                keep_recent_records: 1,
            },
        )
        .unwrap()
    }

    async fn records(&self) -> Vec<AgentSessionRecord> {
        self.store
            .load_session(&AgentSessionId::new("session-1"))
            .await
            .unwrap()
    }

    async fn input_use(&self) -> u64 {
        self.engine
            .project(self.request(1_000_000))
            .await
            .unwrap()
            .used_input_tokens
    }
}

fn default_summarizer() -> Arc<dyn AgentSessionSummarizer> {
    Arc::new(DeterministicExtractiveSessionSummarizer::new(16_384).unwrap())
}

#[tokio::test]
async fn minimum_summary_keeps_artifact_identity_and_continuation_together() {
    use orchestral_core::model_protocol::ModelToolCallId;
    let identity = Digest::sha256("immutable paged tool result").to_string();
    for max_chars in [256, 512, 2_048] {
        let call_id = ModelToolCallId::new("page-call");
        let summary = DeterministicExtractiveSessionSummarizer::new(max_chars)
            .unwrap()
            .summarize(SessionCompactionInput {
                session_id: AgentSessionId::new("paged-summary"),
                source: single_range(11),
                focus_messages: Vec::new(),
                groups: vec![SessionCompactionGroup {
                    source: single_range(11),
                    messages: vec![
                        ModelMessage {
                            role: ModelRole::Assistant,
                            content: vec![ModelContent::ToolCall {
                                call_id: call_id.clone(),
                                name: "read_part".to_owned(),
                                arguments: serde_json::json!({"artifact_ref":identity,"digest":identity,"media_type":"application/json","byte_size":4_096,"offset":128}),
                                extensions: Default::default(),
                            }],
                        },
                        ModelMessage {
                            role: ModelRole::Tool,
                            content: vec![ModelContent::ToolResult {
                                call_id,
                                result: serde_json::json!({"artifact_ref":identity,"digest":identity,"offset":128,"next_offset":256,"bytes_read":128,"total_bytes":4_096,"complete":false,"content":"x".repeat(128)}),
                                is_error: false,
                            }],
                        },
                    ],
                }],
            })
            .await
            .unwrap();
        let ModelContent::Text { text } = &summary.content[0] else {
            panic!("text summary");
        };
        assert!(
            text.contains(&identity),
            "missing Artifact identity at budget {max_chars}"
        );
        assert!(
            text.contains("\"next_offset\":256"),
            "missing continuation at budget {max_chars}: {text}"
        );
        assert!(text.contains("\"complete\":false"));
        assert!(text.contains("session_seq=11..11"));
        assert!(text.contains("status=succeeded"));
        assert!(text.chars().count() <= max_chars);
    }
}

#[tokio::test]
async fn default_extractive_expansion_is_tightened_before_commit() {
    // The unrestricted extractive renderer adds observation and transcript
    // framing to these small completed exchanges. Exercise that real renderer
    // rather than a fixed short summary that cannot expose expansion.
    let old = Fixture::new(&[96, 96, 96], "Inspect the sources, then continue.").await;
    let before = old.input_use().await;
    old.compactor(default_summarizer())
        .compact_active_run_for_pressure(&AgentSessionId::new("session-1"), &RunId::new("current"))
        .await
        .unwrap()
        .unwrap();
    assert!(old.input_use().await > before);

    let fixture = Fixture::new(&[96, 96, 96], "Inspect the sources, then continue.").await;
    let original_records = fixture.records().await;
    let original_projection = fixture
        .engine
        .project(fixture.request(1_000_000))
        .await
        .unwrap();
    let budget = before - 1;
    fixture
        .compactor(default_summarizer())
        .compact_active_run_for_context(
            &fixture.engine,
            fixture.request(budget),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .expect("a bounded version of the extractive summary should fit");
    let projection = fixture
        .engine
        .project(fixture.request(budget))
        .await
        .unwrap();
    assert!(projection.used_input_tokens < before);
    assert!(projection.used_input_tokens <= budget);
    let records = fixture.records().await;
    assert_eq!(
        &records[..original_records.len()],
        original_records.as_slice()
    );
    assert_eq!(records.len(), original_records.len() + 1);
    let replay = fixture
        .engine
        .project(SessionContextRequest {
            through_session_seq: Some(original_records.len() as u64),
            ..fixture.request(1_000_000)
        })
        .await
        .unwrap();
    assert_eq!(replay.messages, original_projection.messages);
}

#[tokio::test]
async fn summary_only_context_can_be_compacted_again_without_new_exchange() {
    let fixture = Fixture::new(&[12_000], "Continue using the recorded inspection.").await;
    let originals = fixture.records().await;
    let compactor = fixture.compactor(default_summarizer());
    let first_budget = fixture.input_use().await / 2;
    let first = compactor
        .compact_active_run_for_context(
            &fixture.engine,
            fixture.request(first_budget),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .unwrap();
    let first_use = fixture.input_use().await;
    let second_budget = first_use * 3 / 4;
    let second = compactor
        .compact_active_run_for_context(
            &fixture.engine,
            fixture.request(second_budget),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .expect("the live summary remains a compactable producer");
    let AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } = &second.payload else {
        panic!("expected pressure compaction");
    };
    assert_eq!(*source, single_range(first.session_seq));
    let records = fixture.records().await;
    assert_eq!(&records[..originals.len()], originals.as_slice());
    let expanded = original_compaction_groups(&records, source).unwrap();
    assert_eq!(expanded.len(), 1);
    assert_eq!(expanded[0].source, single_range(2));
    assert!(expanded[0]
        .messages
        .iter()
        .all(|message| message.role != ModelRole::System));
    let projection = fixture
        .engine
        .project(fixture.request(second_budget))
        .await
        .unwrap();
    assert!(projection.used_input_tokens < first_use);
    assert!(projection.used_input_tokens <= second_budget);
}

#[tokio::test]
async fn oversized_latest_exchange_is_compacted_as_a_complete_group() {
    let fixture = Fixture::new(&[32, 16_000], "Inspect the evidence and finish.").await;
    let originals = fixture.records().await;
    let budget = fixture.input_use().await / 3;
    let record = fixture
        .compactor(default_summarizer())
        .compact_active_run_for_context(
            &fixture.engine,
            fixture.request(budget),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .expect("retaining the newest exchange is optional under pressure");
    let AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } = &record.payload else {
        panic!("expected pressure compaction");
    };
    assert_eq!(source.first_session_seq, 2);
    assert_eq!(source.last_session_seq, 3);
    let records = fixture.records().await;
    assert_eq!(&records[..originals.len()], originals.as_slice());
    let expanded = original_compaction_groups(&records, source).unwrap();
    assert_eq!(expanded.len(), 2);
    for group in expanded {
        assert!(group
            .messages
            .iter()
            .flat_map(|message| &message.content)
            .any(|content| matches!(content, ModelContent::ToolCall { .. })));
        assert!(group
            .messages
            .iter()
            .flat_map(|message| &message.content)
            .any(|content| matches!(content, ModelContent::ToolResult { .. })));
    }
    let projection = fixture
        .engine
        .project(fixture.request(budget))
        .await
        .unwrap();
    assert!(projection.used_input_tokens <= budget);
    assert!(projection
        .messages
        .iter()
        .flat_map(|message| &message.content)
        .all(|content| !matches!(
            content,
            ModelContent::ToolCall { .. } | ModelContent::ToolResult { .. }
        )));
}

struct ExpandingSummarizer {
    calls: AtomicUsize,
}

#[async_trait]
impl AgentSessionSummarizer for ExpandingSummarizer {
    fn descriptor(&self) -> SessionSummarizerDescriptor {
        SessionSummarizerDescriptor {
            strategy: "test-expanding-summary".to_owned(),
            model: None,
            version: "1".to_owned(),
            config_digest: Digest::sha256("test-expanding-summary/v1"),
        }
    }

    // Deliberately use the trait's default budget method: an external
    // summarizer may ignore the hint, but cannot bypass full-input metering.
    async fn summarize(
        &self,
        _input: SessionCompactionInput,
    ) -> Result<ModelMessage, SessionContextError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ModelMessage::text(
            ModelRole::System,
            "expanded ".repeat(8_000),
        ))
    }
}

#[tokio::test]
async fn immutable_context_overflow_does_not_summarize_or_append() {
    let task = "Keep this caller instruction intact. ".repeat(300);
    let fixture = Fixture::new(&[96], &task).await;
    let originals = fixture.records().await;
    let summarizer = Arc::new(ExpandingSummarizer {
        calls: AtomicUsize::new(0),
    });
    let compacted = fixture
        .compactor(summarizer.clone())
        .compact_active_run_for_context(
            &fixture.engine,
            fixture.request(1_000),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap();
    assert!(compacted.is_none());
    assert_eq!(summarizer.calls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.records().await, originals);
    assert!(matches!(
        fixture.engine.project(fixture.request(1_000)).await,
        Err(SessionContextError::ContextOverflow { .. })
    ));
}

#[tokio::test]
async fn summarizer_ignoring_budget_cannot_commit_an_expanding_candidate() {
    let fixture = Fixture::new(&[300, 300], "Continue after inspection.").await;
    let originals = fixture.records().await;
    let before = fixture.input_use().await;
    let summarizer = Arc::new(ExpandingSummarizer {
        calls: AtomicUsize::new(0),
    });
    let compacted = fixture
        .compactor(summarizer.clone())
        .compact_active_run_for_context(
            &fixture.engine,
            fixture.request(before - 1),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap();
    assert!(compacted.is_none());
    assert!(summarizer.calls.load(Ordering::SeqCst) > 0);
    assert_eq!(fixture.records().await, originals);
    assert_eq!(fixture.input_use().await, before);
}

struct PlanningMeter;

impl ModelTokenMeter for PlanningMeter {
    fn supports_observed_prefix_estimation(&self) -> bool {
        true
    }

    fn meter_descriptor(&self) -> ModelTokenMeterDescriptor {
        ModelTokenMeterDescriptor {
            strategy: "test-json-planning-and-bound".to_owned(),
            version: "1".to_owned(),
            accounting: ModelTokenAccounting::ConservativeUpperBound,
            config_digest: Digest::sha256("test-json-planning-and-bound/v1"),
        }
    }

    fn count_request_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<u64, ModelError> {
        JsonSizeTokenMeter::default().count_request_input(messages, tools)
    }

    fn estimate_context_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<ModelContextEstimate, ModelError> {
        Ok(ModelContextEstimate {
            tokens: self.count_request_input(messages, tools)?.div_ceil(3),
            accounting: ModelTokenAccounting::Estimated,
        })
    }
}

#[tokio::test]
async fn planning_compaction_can_preserve_an_observed_prefix_above_the_raw_subset_budget() {
    use crate::session_context::observed_prefix::ObservedPrefixAnchor;
    use orchestral_core::agent_protocol::wire::{ArtifactRef, ArtifactRefWithDigest};
    use orchestral_core::model_protocol::ModelRequestId;

    let seed = Fixture::new(
        &[96, 96, 1_800],
        "Continue after inspecting the retained source.",
    )
    .await;
    let store = Arc::new(InMemoryAgentSessionJournalStore::default());
    let artifact = ArtifactRefWithDigest {
        artifact_ref: ArtifactRef::new("retained-source"),
        digest: Digest::sha256("retained source bytes"),
    };
    for mut record in seed.records().await {
        if record.session_seq == 2 {
            let AgentSessionEvent::ToolExchangeCommitted {
                tool,
                retained_artifacts,
                ..
            } = &mut record.payload
            else {
                panic!("expected the first inspection exchange");
            };
            let ModelContent::ToolResult { result, .. } = &mut tool.content[0] else {
                panic!("expected the inspection result");
            };
            *result = serde_json::json!({"kind":"artifact", "artifact": artifact});
            retained_artifacts.push(artifact.clone());
        }
        store
            .append(AgentSessionEventDraft {
                event_id: record.event_id,
                session_id: record.session_id,
                run_id: record.run_id,
                payload: record.payload,
            })
            .await
            .unwrap();
    }
    let fixture = Fixture {
        engine: AgentSessionContextEngine::new(store.clone(), Arc::new(PlanningMeter)),
        store,
    };
    let request = |budget| SessionContextRequest {
        system_message: Some(ModelMessage::text(
            ModelRole::System,
            "Preserve all Host rules and task instructions. ".repeat(160),
        )),
        ..fixture.request(budget)
    };
    let original = fixture.engine.project(request(100_000)).await.unwrap();
    let prefix = &original.messages[..6];
    let config = request(100_000).config_digest;
    let anchor = ObservedPrefixAnchor {
        run_id: RunId::new("current"),
        config_digest: config.clone(),
        source_request_id: ModelRequestId::new("observed-prefix-request"),
        input: fixture
            .engine
            .planning_trace(prefix, &request(100_000).tools, None)
            .unwrap()
            .unwrap()
            .input,
        observed_input_tokens: 1_000,
    };
    let engine =
        fixture
            .engine
            .with_observed_prefix(&RunId::new("current"), &config, Some(&anchor), &[]);
    let policy = ContextTokenPolicy::Planning;
    let before = engine
        .context_input_tokens(&original.messages, &request(100_000).tools, policy)
        .unwrap();
    let budget = before - 1;
    // Removing compactable groups also removes part of the observed prefix.
    // Its uncalibrated estimate is NOT a lower bound on a full candidate that
    // keeps that prefix and replaces only the newest completed exchange.
    let immutable = &original.messages[..4];
    assert!(
        engine
            .context_input_tokens(immutable, &request(budget).tools, policy)
            .unwrap()
            > budget
    );
    let originals = fixture.records().await;
    let compacted = fixture
        .compactor(default_summarizer())
        .compact_active_run_for_context(&engine, request(budget), policy)
        .await
        .unwrap()
        .expect("the newer exchange can shrink without changing the observed prefix");
    let AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } = compacted.payload else {
        panic!("expected an active Run compaction");
    };
    assert_eq!(source, single_range(4));
    let projected = engine
        .project_with_policy(request(budget), policy)
        .await
        .unwrap();
    assert_eq!(&projected.messages[..prefix.len()], prefix);
    assert!(projected.context_estimate.unwrap().tokens <= budget);
    assert_eq!(&fixture.records().await[..originals.len()], &originals);
    let historical = engine
        .project_with_policy(
            SessionContextRequest {
                through_session_seq: Some(originals.len() as u64),
                ..request(100_000)
            },
            policy,
        )
        .await
        .unwrap();
    assert_eq!(historical.messages, original.messages);
}

struct BudgetFillingSummarizer;

#[async_trait]
impl AgentSessionSummarizer for BudgetFillingSummarizer {
    fn descriptor(&self) -> SessionSummarizerDescriptor {
        SessionSummarizerDescriptor {
            strategy: "test-budget-sized-summary".to_owned(),
            model: None,
            version: "1".to_owned(),
            config_digest: Digest::sha256("test-budget-sized-summary/v1"),
        }
    }

    async fn summarize(
        &self,
        _input: SessionCompactionInput,
    ) -> Result<ModelMessage, SessionContextError> {
        Ok(ModelMessage::text(
            ModelRole::System,
            "Recorded observation.",
        ))
    }

    async fn summarize_with_char_budget(
        &self,
        _input: SessionCompactionInput,
        max_chars: usize,
    ) -> Result<ModelMessage, SessionContextError> {
        Ok(ModelMessage::text(ModelRole::System, ".".repeat(max_chars)))
    }
}

#[tokio::test]
async fn pressure_uses_selected_policy_with_full_system_and_tool_overhead() {
    let fixture = Fixture::new(&[12_000], "Keep the inspection available.").await;
    let engine = AgentSessionContextEngine::new(fixture.store.clone(), Arc::new(PlanningMeter));
    let request = |budget| {
        let mut request = fixture.request(budget);
        request.system_message = Some(ModelMessage::text(
            ModelRole::System,
            "Host permission policy remains authoritative. ".repeat(12),
        ));
        request.tools[0].description = "Only inspect sources within the granted roots. ".repeat(12);
        request
    };
    let before = engine
        .project(request(1_000_000))
        .await
        .unwrap()
        .used_input_tokens;
    let budget = before / 4;
    assert!(matches!(
        engine
            .project_with_policy(request(budget), ContextTokenPolicy::Planning)
            .await,
        Err(SessionContextError::ContextOverflow { .. })
    ));
    let compactor = fixture.compactor(Arc::new(BudgetFillingSummarizer));
    compactor
        .compact_active_run_for_context(&engine, request(budget), ContextTokenPolicy::Planning)
        .await
        .unwrap()
        .unwrap();
    let planning = engine
        .project_with_policy(request(budget), ContextTokenPolicy::Planning)
        .await
        .unwrap();
    assert!(planning.context_estimate.unwrap().tokens <= budget);
    assert!(planning.used_input_tokens > budget);
    assert!(matches!(
        engine.project(request(budget)).await,
        Err(SessionContextError::ContextOverflow { .. })
    ));

    // The same immutable facts and tool schemas must now fit the strict
    // accounting policy; the earlier planning estimate cannot authorize it.
    compactor
        .compact_active_run_for_context(&engine, request(budget), ContextTokenPolicy::UpperBound)
        .await
        .unwrap()
        .unwrap();
    let strict = engine.project(request(budget)).await.unwrap();
    assert!(strict.used_input_tokens <= budget);
    assert!(strict.context_estimate.is_none());
    assert_eq!(
        strict.messages.first(),
        request(budget).system_message.as_ref()
    );
}

#[tokio::test]
async fn historical_context_budget_caps_accumulated_summaries_and_summarizer_elides_inline_data_uris(
) {
    let fixture = Fixture::new(&[], "initial").await;
    let session_id = AgentSessionId::new("session-1");
    let summarizer = DeterministicExtractiveSessionSummarizer::new(4096).unwrap();

    // A user message containing a large inline data[image/png] payload must have
    // the base64 blob stripped by the extractive summarizer.
    let inline_image_msg = format!(
        "[Image #1] 一直出现这个问题 | data[image/png]={}",
        "A".repeat(32_000)
    );
    append_input(&fixture.store, 2, "run-img", inline_image_msg).await;
    let records = fixture.records().await;
    let source = single_range(records.last().unwrap().session_seq);
    let summary_msg = summarizer
        .summarize(SessionCompactionInput {
            session_id: session_id.clone(),
            groups: original_compaction_groups(&records, &source).unwrap(),
            source,
            focus_messages: Vec::new(),
        })
        .await
        .unwrap();
    let ModelContent::Text { text } = &summary_msg.content[0] else {
        panic!("expected text summary");
    };
    assert!(text.contains("<inline data omitted"));
    assert!(!text.contains(&"A".repeat(64)));

    // Multiple historical compaction summaries separated by barriers must be capped
    // by the historical context budget (25% of input budget),
    // deferring older summaries instead of accumulating without bound.
    let fixture = Fixture::new(&[], "initial").await;
    let compactor = fixture.compactor(default_summarizer());
    for index in 0..6_u64 {
        let run_name = format!("old-run-{index}");
        append_tool_exchange(&fixture.store, index + 10, &run_name, 8_000).await;
        let records = fixture.records().await;
        let last_seq = records.last().unwrap().session_seq;
        compactor
            .commit_active_run_summary(
                &records,
                &RunId::new(run_name),
                single_range(last_seq),
                ModelMessage::text(
                    ModelRole::Assistant,
                    format!("summary-{index}: {}", "x".repeat(6_000)),
                ),
            )
            .await
            .unwrap()
            .unwrap();
    }
    append_input(
        &fixture.store,
        99,
        "current",
        "follow up question".to_owned(),
    )
    .await;
    let mut request = fixture.request(96_000);
    request.history_limit = 64;
    let projected = fixture.engine.project(request).await.unwrap();
    assert!(
        !projected.deferred_ranges.is_empty(),
        "older historical summaries exceeding this request's historical allowance must be deferred"
    );
    assert!(projected.used_input_tokens <= 28_000);
    let mut large_request = fixture.request(1_000_000);
    large_request.history_limit = 64;
    let large_projection = fixture.engine.project(large_request).await.unwrap();
    assert!(large_projection.deferred_ranges.is_empty());
    let text = serde_json::to_string(&large_projection.messages).unwrap();
    for index in 0..6 {
        assert!(text.contains(&format!("summary-{index}:")));
    }
}

#[tokio::test]
async fn soft_pressure_preserves_the_configured_recent_exchanges_across_repeated_calls() {
    let fixture = Fixture::new(&[8_000; 6], "Inspect and implement").await;
    let compactor = AgentSessionCompactor::new(
        fixture.store.clone(),
        default_summarizer(),
        SessionCompactionPolicy {
            minimum_source_records: 2,
            keep_recent_records: 3,
        },
    )
    .unwrap();
    let originals = fixture.records().await;
    let recent = originals[originals.len() - 3..].to_vec();
    let compacted = compactor
        .compact_active_run_for_working_set(
            &fixture.engine,
            fixture.request(10_000),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .expect("older exchanges can be summarized");
    let AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } = compacted.payload else {
        panic!("expected active summary");
    };
    assert!(recent
        .iter()
        .all(|record| !source.contains(record.session_seq)));
    let before = fixture.records().await;
    assert!(compactor
        .compact_active_run_for_working_set(
            &fixture.engine,
            fixture.request(1_000),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .is_none());
    assert_eq!(fixture.records().await, before);
    let groups = replay_groups(&before, &RunId::new("current"), &BTreeMap::new()).unwrap();
    for original in recent {
        let AgentSessionEvent::ToolExchangeCommitted {
            assistant, tool, ..
        } = original.payload
        else {
            panic!("tool result");
        };
        let group = groups
            .values()
            .find(|group| group.producer_seq == original.session_seq)
            .unwrap();
        assert_eq!(group.messages, vec![assistant, tool]);
    }
}

#[tokio::test]
async fn soft_pressure_does_not_summarize_when_only_the_recent_tail_remains() {
    let fixture = Fixture::new(&[40_000; 3], "Keep complete recent observations").await;
    let compactor = AgentSessionCompactor::new(
        fixture.store.clone(),
        default_summarizer(),
        SessionCompactionPolicy {
            minimum_source_records: 2,
            keep_recent_records: 16,
        },
    )
    .unwrap();
    let before = fixture.records().await;
    assert!(compactor
        .compact_active_run_for_working_set(
            &fixture.engine,
            fixture.request(20_000),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .is_none());
    assert_eq!(fixture.records().await, before);
}

struct FallbackSummarizer;

#[async_trait]
impl AgentSessionSummarizer for FallbackSummarizer {
    fn descriptor(&self) -> SessionSummarizerDescriptor {
        SessionSummarizerDescriptor {
            strategy: "model-assisted".to_owned(),
            model: Some("test".to_owned()),
            version: "1".to_owned(),
            config_digest: Digest::sha256("fallback fixture"),
        }
    }
    async fn summarize(
        &self,
        _input: SessionCompactionInput,
    ) -> Result<ModelMessage, SessionContextError> {
        Ok(ModelMessage::text(
            ModelRole::Assistant,
            "recover originals through session_read",
        ))
    }
    async fn generate(
        &self,
        input: SessionCompactionInput,
    ) -> Result<SessionSummaryGeneration, SessionContextError> {
        Ok(SessionSummaryGeneration {
            message: self.summarize(input).await?,
            descriptor: DeterministicExtractiveSessionSummarizer::new(1024)?.descriptor(),
            fallback_reason: Some("model_timeout".to_owned()),
        })
    }
    async fn generate_with_char_budget(
        &self,
        input: SessionCompactionInput,
        _: usize,
    ) -> Result<SessionSummaryGeneration, SessionContextError> {
        self.generate(input).await
    }
}

#[tokio::test]
async fn soft_summary_failure_keeps_raw_context_and_hard_fallback_records_actual_provenance() {
    let fixture = Fixture::new(&[40_000; 4], "Continue the current task").await;
    let compactor = fixture.compactor(Arc::new(FallbackSummarizer));
    let before = fixture.records().await;
    assert!(compactor
        .compact_active_run_for_working_set(
            &fixture.engine,
            fixture.request(10_000),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .is_none());
    assert_eq!(fixture.records().await, before);
    let record = compactor
        .compact_active_run_for_context(
            &fixture.engine,
            fixture.request(10_000),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .unwrap();
    let AgentSessionEvent::ActiveRunCompactionCommitted {
        strategy,
        model,
        version,
        ..
    } = record.payload
    else {
        panic!("active summary");
    };
    assert_eq!(strategy, "deterministic-extractive/fallback:model_timeout");
    assert_eq!(model, None);
    assert_eq!(version, "12");
}

#[tokio::test]
async fn shrink_capped_summary_before_replacing_the_latest_tool_observation() {
    let fixture = Fixture::new(&[24_000, 24_000, 2_000], "Inspect the last result.").await;
    let compactor = fixture.compactor(Arc::new(
        DeterministicExtractiveSessionSummarizer::new(4096).unwrap(),
    ));
    let current = fixture
        .engine
        .project(fixture.request(100_000))
        .await
        .unwrap();
    let recent = &current.messages[current.messages.len() - 2..];
    let budget = Fixture::new(&[2_000], "Inspect the last result.")
        .await
        .input_use()
        .await
        + 1_600;
    let commit = compactor
        .compact_active_run_for_context(
            &fixture.engine,
            fixture.request(budget),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .unwrap();
    let AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } = &commit.payload else {
        panic!("expected pressure compaction")
    };
    assert_eq!(source.last_session_seq, 3);
    let next = fixture
        .engine
        .project(fixture.request(budget))
        .await
        .unwrap();
    assert!(next.messages.ends_with(recent));
    assert!(next.used_input_tokens <= budget);
}

#[tokio::test]
async fn shrink_prior_summary_before_replacing_a_lone_new_tool_observation() {
    let fixture = Fixture::new(&[24_000], "Inspect the last result.").await;
    let compactor = fixture.compactor(Arc::new(
        DeterministicExtractiveSessionSummarizer::new(4096).unwrap(),
    ));
    let first = compactor
        .compact_active_run_for_context(
            &fixture.engine,
            fixture.request(8_000),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .unwrap();
    append_tool_exchange(&fixture.store, 2, "current", 2_000).await;
    let current = fixture
        .engine
        .project(fixture.request(100_000))
        .await
        .unwrap();
    let budget = current.used_input_tokens - 1;
    let commit = compactor
        .compact_active_run_for_context(
            &fixture.engine,
            fixture.request(budget),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap()
        .unwrap();
    let AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } = &commit.payload else {
        panic!("expected pressure compaction")
    };
    assert_eq!(source, &single_range(first.session_seq));
    let next = fixture
        .engine
        .project(fixture.request(budget))
        .await
        .unwrap();
    assert!(next
        .messages
        .ends_with(&current.messages[current.messages.len() - 2..]));
    assert!(next.used_input_tokens <= budget);
}

#[tokio::test]
async fn early_pressure_keeps_recent_raw_exchanges_across_successive_summaries() {
    let fixture = Fixture::new(&[6_000; 8], "Compare the results").await;
    let compactor = AgentSessionCompactor::new(
        fixture.store.clone(),
        Arc::new(DeterministicExtractiveSessionSummarizer::new(2048).unwrap()),
        SessionCompactionPolicy {
            minimum_source_records: 32,
            keep_recent_records: 16,
        },
    )
    .unwrap();
    for pass in 0..2 {
        if pass == 1 {
            for seq in 9..=16 {
                append_tool_exchange(&fixture.store, seq, "current", 6_000).await;
            }
        }
        let before = fixture.records().await;
        let budget = fixture.input_use().await * 3 / 4;
        let record = compactor
            .compact_active_run_for_context(
                &fixture.engine,
                fixture.request(budget),
                ContextTokenPolicy::UpperBound,
            )
            .await
            .unwrap()
            .unwrap();
        let AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } = record.payload else {
            panic!("active summary")
        };
        assert!(before
            .iter()
            .rev()
            .take(4)
            .all(|r| !source.contains(r.session_seq)));
        assert!(fixture.input_use().await <= budget);
    }
}
