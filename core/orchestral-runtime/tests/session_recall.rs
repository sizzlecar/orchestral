use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use orchestral_core::agent_protocol::{
    spi::InMemoryAgentJournalStore,
    wire::{AgentSessionId, ProviderBindingRef, RunId},
};
use orchestral_core::agent_session::{
    AgentSessionEvent, AgentSessionEventDraft, AgentSessionEventId, AgentSessionJournalStore,
    InMemoryAgentSessionJournalStore,
};
use orchestral_core::model_protocol::*;
use orchestral_core::session_recall::{SessionReadChunk, SessionReadPage};
use orchestral_core::tool_protocol::*;
use orchestral_runtime::{
    tools::{guarded_session_read_descriptor, GuardedSessionReadExecutor},
    AgentClient, AgentController, GenericAgentConfig, GuardedToolResult, GuardedToolRuntime,
    InternalGenericAgentProvider, JsonSizeTokenMeter,
};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

struct Model;

#[async_trait]
impl ModelBackend for Model {
    fn descriptor(&self) -> ModelDescriptor {
        ModelDescriptor {
            backend_id: "recall-test".into(),
            capabilities: Default::default(),
            extensions: Default::default(),
        }
    }
    async fn start(
        &self,
        request: ModelRequest,
        _: CancellationToken,
    ) -> Result<ModelStream, ModelError> {
        Ok(Box::pin(futures_util::stream::iter(
            [
                ModelEvent::TextDelta {
                    delta: "recorded answer".into(),
                },
                ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                },
            ]
            .into_iter()
            .enumerate()
            .map(move |(i, payload)| {
                Ok(ModelStreamEvent {
                    request_id: request.request_id.clone(),
                    event_id: ModelEventId::new(format!("e-{i}")),
                    sequence: i as u64 + 1,
                    payload,
                })
            }),
        )))
    }
}

struct Fixture {
    runtime: GuardedToolRuntime<InMemoryApprovalCapabilityStore>,
    bounds: ToolPolicyBounds,
    sessions: Arc<InMemoryAgentSessionJournalStore>,
    run: RunId,
}

impl Fixture {
    async fn new() -> Self {
        let runs = Arc::new(InMemoryAgentJournalStore::default());
        let sessions = Arc::new(InMemoryAgentSessionJournalStore::default());
        let provider = InternalGenericAgentProvider::new_with_session_journal(
            Arc::new(Model),
            GenericAgentConfig::new("recall-agent", "test"),
            sessions.clone(),
            Arc::new(JsonSizeTokenMeter::default()),
        )
        .unwrap();
        let controller = Arc::new(
            AgentController::with_journal_store(
                Arc::new(provider),
                ProviderBindingRef::new("test"),
                runs.clone(),
            )
            .unwrap(),
        );
        let client = AgentClient::new(controller.clone(), AgentSessionId::new("a"));
        let handle = client
            .start_text("Keep names unchanged. 中文🙂".repeat(60))
            .await
            .unwrap();
        handle.wait_until_blocked().await.unwrap();
        let other = AgentClient::new(controller, AgentSessionId::new("b"))
            .start_text("OTHER_SESSION_PRIVATE_VALUE")
            .await
            .unwrap();
        other.wait_until_blocked().await.unwrap();
        let bounds = ToolPolicyBounds {
            allowed_effects: BTreeSet::from([EffectScope::SessionRead]),
            approval: ApprovalPolicy::NotRequired,
            max_output_bytes: Some(4096),
            ..Default::default()
        };
        let runtime = GuardedToolRuntime::new(
            HostToolPolicy {
                bounds: bounds.clone(),
            },
            HostApprovalVerifier::new(
                b"0123456789abcdef0123456789abcdef",
                InMemoryApprovalCapabilityStore::default(),
            )
            .unwrap(),
        )
        .unwrap();
        runtime
            .register(
                guarded_session_read_descriptor(ToolRestriction {
                    bounds: bounds.clone(),
                }),
                Arc::new(GuardedSessionReadExecutor::new(runs, sessions.clone())),
            )
            .unwrap();
        Self {
            runtime,
            bounds,
            sessions,
            run: handle.run_id().clone(),
        }
    }

    async fn call(&self, id: &str, arguments: Value, allowed: bool) -> GuardedToolResult {
        let mut bounds = self.bounds.clone();
        if !allowed {
            bounds.allowed_effects.clear();
        }
        self.runtime
            .invoke(
                ToolInvocation {
                    run_id: self.run.clone(),
                    call_id: ToolCallId::new(id),
                    tool_id: ToolId::new("orchestral/session_read/v1"),
                    arguments,
                },
                RunToolGrant { bounds },
                None,
                CancellationToken::new(),
            )
            .await
    }

    async fn append(&self) {
        self.sessions
            .append(AgentSessionEventDraft {
                event_id: AgentSessionEventId::new("late-input"),
                session_id: AgentSessionId::new("a"),
                run_id: self.run.clone(),
                payload: AgentSessionEvent::RunInputCommitted {
                    message: ModelMessage::text(ModelRole::User, "newly appended user correction"),
                },
            })
            .await
            .unwrap();
    }
}

fn output(result: GuardedToolResult) -> Value {
    match result {
        GuardedToolResult::Outcome {
            outcome:
                ToolOutcome::Completed {
                    output: ToolOutput::Inline(value),
                },
            ..
        } => value,
        other => panic!("expected inline recall output: {other:?}"),
    }
}

#[tokio::test]
async fn recall_is_session_scoped_guarded_and_effect_replay_is_stable() {
    let f = Fixture::new().await;
    let private = output(
        f.call(
            "private",
            json!({"query": "OTHER_SESSION_PRIVATE_VALUE"}),
            true,
        )
        .await,
    );
    assert!(private["records"].as_array().unwrap().is_empty());
    let spoof = f.call("spoof", json!({"session_id": "b"}), true).await;
    assert!(!matches!(
        spoof,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Completed { .. },
            ..
        }
    ));
    let denied = f.call("denied", json!({}), false).await;
    assert!(!matches!(
        denied,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Completed { .. },
            ..
        }
    ));
    let first = output(f.call("cached", json!({}), true).await);
    f.append().await;
    let cached = f.call("cached", json!({}), true).await;
    assert!(matches!(
        cached,
        GuardedToolResult::Outcome { cached: true, .. }
    ));
    assert_eq!(output(cached), first);
}

#[tokio::test]
async fn recall_pages_an_immutable_prefix_and_reassembles_exact_unicode_fields() {
    let f = Fixture::new().await;
    let first: SessionReadPage =
        serde_json::from_value(output(f.call("page-1", json!({"limit": 1}), true).await)).unwrap();
    assert_eq!(first.records.len(), 1);
    assert!(!first.complete);
    f.append().await;
    let second: SessionReadPage = serde_json::from_value(output(f.call("page-2", json!({"after_seq": first.next_after_seq, "through_seq": first.through_seq, "limit": 1}), true).await)).unwrap();
    assert!(second.complete);
    assert_eq!(second.records[0].session_seq, 2);
    let mut offset = 0;
    let mut content = String::new();
    loop {
        let chunk: SessionReadChunk = serde_json::from_value(output(f.call(&format!("chunk-{offset}"), json!({"session_seq": 1, "json_pointer": "/payload/message/content/0/text", "offset": offset, "max_bytes": 37, "through_seq": first.through_seq}), true).await)).unwrap();
        assert_eq!(chunk.digest, first.records[0].digest);
        content.push_str(&chunk.content);
        if chunk.complete {
            break;
        }
        assert!(chunk.next_offset > offset);
        offset = chunk.next_offset;
    }
    assert_eq!(
        serde_json::from_str::<String>(&content).unwrap(),
        "Keep names unchanged. 中文🙂".repeat(60)
    );
    // Mid-character UTF-8 byte offsets are aligned down to the start of the
    // multi-byte codepoint so estimated offsets on CJK/emoji text do not fail.
    let aligned: SessionReadChunk = serde_json::from_value(output(
        f.call(
            "chunk-mid-char",
            json!({
                "session_seq": 1,
                "json_pointer": "/payload/message/content/0/text",
                "offset": 24,
                "max_bytes": 16,
                "through_seq": first.through_seq
            }),
            true,
        )
        .await,
    ))
    .unwrap();
    assert_eq!(aligned.offset, 23);
    assert!(aligned.content.starts_with("中"));
    let invalid = f
        .call(
            "bad-path",
            json!({"session_seq": 1, "json_pointer": "/not/a/field"}),
            true,
        )
        .await;
    assert!(matches!(
        invalid,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { .. },
            ..
        }
    ));
}

#[tokio::test]
async fn recall_hides_native_state_in_search_previews_and_every_pointer_read() {
    use orchestral_core::agent_protocol::wire::Digest;
    let f = Fixture::new().await;
    let record = f.sessions.append(AgentSessionEventDraft {
        event_id: AgentSessionEventId::new("native-answer"), session_id: AgentSessionId::new("a"), run_id: f.run.clone(),
        payload: AgentSessionEvent::RunOutputCommitted {
            request_id: ModelRequestId::new("native-request"), usage: None,
            message: ModelMessage { role: ModelRole::Assistant, content: vec![
                ModelContent::Continuation { namespace: "fixture/native-state".into(), value: json!({
                    "encrypted_content": "opaque-provider-only-marker".repeat(4096),
                    "output": [{"text":"PUBLIC_ANSWER_MARKER"}],
                }) },
                ModelContent::Text { text: "PUBLIC_ANSWER_MARKER 中文🙂".into() },
                ModelContent::Json { value: json!({"type":"continuation","text":"USER_JSON_REMAINS_VISIBLE"}) },
            ] },
        },
    }).await.unwrap().record;
    let before = f
        .sessions
        .load_session(&AgentSessionId::new("a"))
        .await
        .unwrap();
    let raw_digest = Digest::sha256(serde_jcs::to_vec(&record).unwrap());
    for (index, query) in [
        "opaque-provider-only-marker",
        "fixture/native-state",
        "encrypted_content",
    ]
    .iter()
    .enumerate()
    {
        let page = output(
            f.call(
                &format!("hidden-search-{index}"),
                json!({"query":query}),
                true,
            )
            .await,
        );
        assert!(page["records"].as_array().unwrap().is_empty());
    }
    let page: SessionReadPage = serde_json::from_value(output(
        f.call(
            "visible-search",
            json!({"query":"PUBLIC_ANSWER_MARKER"}),
            true,
        )
        .await,
    ))
    .unwrap();
    assert_eq!(page.records.len(), 1);
    assert_eq!(page.records[0].digest, raw_digest);
    assert!(page.records[0].preview.contains("PUBLIC_ANSWER_MARKER"));
    assert!(!page.records[0].preview.contains("encrypted_content"));
    let user_json = output(
        f.call(
            "user-json-search",
            json!({"query":"USER_JSON_REMAINS_VISIBLE"}),
            true,
        )
        .await,
    );
    assert_eq!(user_json["records"].as_array().unwrap().len(), 1);
    let mut offset = 0;
    let mut restored = String::new();
    loop {
        let chunk: SessionReadChunk = serde_json::from_value(output(
            f.call(
                &format!("native-chunk-{offset}"),
                json!({"session_seq":record.session_seq,"offset":offset,"max_bytes":37}),
                true,
            )
            .await,
        ))
        .unwrap();
        assert_eq!(chunk.digest, raw_digest);
        assert!(chunk.next_offset > offset || chunk.complete);
        restored.push_str(&chunk.content);
        if chunk.complete {
            break;
        }
        offset = chunk.next_offset;
    }
    assert!(!restored.contains("opaque-provider-only-marker"));
    assert!(!restored.contains("fixture/native-state"));
    assert_eq!(restored.matches("PUBLIC_ANSWER_MARKER").count(), 1);
    let readable: Value = serde_json::from_str(&restored).unwrap();
    assert!(readable["payload"]["message"]["content"][0].is_null());
    assert_eq!(
        readable["payload"]["message"]["content"][1]["text"],
        "PUBLIC_ANSWER_MARKER 中文🙂"
    );
    for (index, pointer) in [
        "/payload/message/content/0",
        "/payload/message/content/0/value",
        "/payload/message/content/0/value/encrypted_content",
    ]
    .iter()
    .enumerate()
    {
        let result = f
            .call(
                &format!("private-pointer-{index}"),
                json!({"session_seq":record.session_seq,"json_pointer":pointer}),
                true,
            )
            .await;
        assert!(matches!(
            result,
            GuardedToolResult::Outcome {
                outcome: ToolOutcome::Rejected { .. },
                ..
            }
        ));
    }
    assert_eq!(
        f.sessions
            .load_session(&AgentSessionId::new("a"))
            .await
            .unwrap(),
        before,
        "recall must never rewrite journal facts or digest chains"
    );
}

#[tokio::test]
async fn recall_tool_extensions_and_inline_images_cannot_bypass_the_readable_view() {
    let f = Fixture::new().await;
    let call_id = ModelToolCallId::new("visible-call");
    let record = f
        .sessions
        .append(AgentSessionEventDraft {
            event_id: AgentSessionEventId::new("native-tool-exchange"),
            session_id: AgentSessionId::new("a"),
            run_id: f.run.clone(),
            payload: AgentSessionEvent::ToolExchangeCommitted {
                request_id: ModelRequestId::new("native-tool-request"),
                retained_artifacts: vec![],
                usage: None,
                assistant: ModelMessage {
                    role: ModelRole::Assistant,
                    content: vec![ModelContent::ToolCall {
                        call_id: call_id.clone(),
                        name: "example".into(),
                        arguments: json!({"query":"VISIBLE_QUERY"}),
                        extensions: std::collections::BTreeMap::from([(
                            "fixture/native".into(),
                            json!("PRIVATE_NATIVE_SIGNATURE"),
                        )]),
                    }],
                },
                tool: ModelMessage {
                    role: ModelRole::Tool,
                    content: vec![ModelContent::ToolResult {
                        call_id,
                        result: json!({"type":"continuation","body":"line ".repeat(1200),"value":"VISIBLE_TOOL_RESULT"}),
                        is_error: false,
                    }],
                },
            },
        })
        .await
        .unwrap()
        .record;
    let hidden = output(
        f.call(
            "extension-search",
            json!({"query":"PRIVATE_NATIVE_SIGNATURE"}),
            true,
        )
        .await,
    );
    assert!(hidden["records"].as_array().unwrap().is_empty());
    let visible = output(
        f.call(
            "result-search",
            json!({"query":"VISIBLE_TOOL_RESULT"}),
            true,
        )
        .await,
    );
    assert_eq!(visible["records"].as_array().unwrap().len(), 1);
    let preview = visible["records"][0]["preview"].as_str().unwrap();
    assert!(preview.contains("VISIBLE_TOOL_RESULT"));
    assert!(!preview.contains("PRIVATE_NATIVE_SIGNATURE"));
    let blocked=f.call("extension-pointer",json!({"session_seq":record.session_seq,"json_pointer":"/payload/assistant/content/0/extensions"}),true).await;
    assert!(matches!(
        blocked,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { .. },
            ..
        }
    ));
    let input = f
        .sessions
        .append(AgentSessionEventDraft {
            event_id: AgentSessionEventId::new("image-input"),
            session_id: AgentSessionId::new("a"),
            run_id: f.run.clone(),
            payload: AgentSessionEvent::RunInputCommitted {
                message: ModelMessage {
                    role: ModelRole::User,
                    content: vec![
                        ModelContent::Text {
                            text: "VISIBLE_IMAGE_QUESTION".into(),
                        },
                        ModelContent::Data {
                            media_type: "image/png".into(),
                            value: json!("PRIVATE_BINARY_IMAGE_PAYLOAD"),
                        },
                    ],
                },
            },
        })
        .await
        .unwrap()
        .record;
    let image = output(
        f.call(
            "image-search",
            json!({"query":"PRIVATE_BINARY_IMAGE_PAYLOAD"}),
            true,
        )
        .await,
    );
    assert!(image["records"].as_array().unwrap().is_empty());
    let blocked=f.call("image-pointer",json!({"session_seq":input.session_seq,"json_pointer":"/payload/message/content/1/value"}),true).await;
    assert!(matches!(
        blocked,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { .. },
            ..
        }
    ));
}

// Search a long readable result behind provider-only state. The byte offset
// must round-trip through the same projection used by whole-record reads.
#[tokio::test]
async fn recall_can_jump_to_a_late_match_in_the_projected_record() {
    let f = Fixture::new().await;
    let record = f
        .sessions
        .append(AgentSessionEventDraft {
            event_id: AgentSessionEventId::new("search-only-metadata"),
            session_id: AgentSessionId::new("a"),
            run_id: f.run.clone(),
            payload: AgentSessionEvent::RunOutputCommitted {
                request_id: ModelRequestId::new("long-answer"),
                usage: None,
                message: ModelMessage {
                    role: ModelRole::Assistant,
                    content: vec![
                        ModelContent::Continuation {
                            namespace: "fixture/private".into(),
                            value: json!({"hidden": "target=private".repeat(1000)}),
                        },
                        ModelContent::Text {
                            text: format!(
                                "{}Target=原文🙂 {}",
                                "İ\n\"中文🙂".repeat(900),
                                "tail ".repeat(100)
                            ),
                        },
                    ],
                },
            },
        })
        .await
        .unwrap()
        .record;
    let seq = record.session_seq;
    let list = output(f.call("list-late", json!({"after_seq":seq-1}), true).await);
    let metadata = output(
        f.call("metadata", json!({"query":"SEARCH-ONLY-METADATA"}), true)
            .await,
    );
    assert_eq!(list["records"], metadata["records"]);
    let prefix = &list["records"][0];
    assert!(prefix.get("match_offset").is_none());
    assert!(!prefix["preview"].as_str().unwrap().contains("Target="));
    let page = output(f.call("locate", json!({"query":"tARGET="}), true).await);
    let hit = &page["records"][0];
    assert_eq!(hit["session_seq"], seq);
    assert_eq!(hit["digest"], prefix["digest"]);
    assert_eq!(hit["truncated"], true);
    let preview = hit["preview"].as_str().unwrap();
    assert!(preview.contains("Target=原文🙂"));
    assert!(!preview.contains("private"));
    assert_eq!(preview.chars().count(), 256);
    let offset = hit["match_offset"].as_u64().unwrap();
    assert!(offset > 4096);
    let chunk: SessionReadChunk = serde_json::from_value(output(
        f.call(
            "jump",
            json!({
                "session_seq":seq,"through_seq":page["through_seq"],"offset":offset,"max_bytes":96
            }),
            true,
        )
        .await,
    ))
    .unwrap();
    assert_eq!(chunk.offset, offset);
    assert!(chunk.content.starts_with("Target=原文🙂"));
    assert_eq!(json!(chunk.digest), hit["digest"]);
}

#[tokio::test]
async fn recall_preserves_the_match_and_page_cursor_with_a_small_output_budget() {
    let mut f = Fixture::new().await;
    f.bounds.max_output_bytes = Some(1152);
    for n in 0..2 {
        f.sessions
            .append(AgentSessionEventDraft {
                event_id: AgentSessionEventId::new(format!("budget-{n}")),
                session_id: AgentSessionId::new("a"),
                run_id: f.run.clone(),
                payload: AgentSessionEvent::RunInputCommitted {
                    message: ModelMessage::text(
                        ModelRole::User,
                        format!("{}needle-{n}{}", "🙂".repeat(300), "🙂".repeat(300)),
                    ),
                },
            })
            .await
            .unwrap();
    }
    let first = output(
        f.call("first-budget", json!({"query":"needle-"}), true)
            .await,
    );
    assert_eq!(first["complete"], false);
    let second = output(f.call("second-budget",json!({
        "query":"needle-","after_seq":first["next_after_seq"],"through_seq":first["through_seq"]
    }),true).await);
    assert_eq!(second["complete"], true);
    for (n, page) in [first, second].iter().enumerate() {
        assert!(serde_jcs::to_vec(page).unwrap().len() <= 1152);
        assert_eq!(page["records"].as_array().unwrap().len(), 1);
        let hit = &page["records"][0];
        assert_eq!(hit["session_seq"], page["next_after_seq"]);
        assert_eq!(hit["truncated"], true);
        assert!(hit["preview"]
            .as_str()
            .unwrap()
            .contains(&format!("needle-{n}")));
    }
}

async fn append_recall_exchange(f: &Fixture, mixed: bool) -> u64 {
    let recall = ModelToolCallId::new("history");
    let mut calls = vec![ModelContent::ToolCall {
        call_id: recall.clone(),
        name: "session_read".into(),
        arguments: json!({"query": "query-copy"}),
        extensions: Default::default(),
    }];
    let mut results = vec![ModelContent::ToolResult {
        call_id: recall,
        result: json!({"preview": "receipt-copy and board-温度=old", "shared": "same-值"}),
        is_error: false,
    }];
    if mixed {
        let other = ModelToolCallId::new("measurement");
        calls.insert(
            0,
            ModelContent::ToolCall {
                call_id: other.clone(),
                name: "read_sensor".into(),
                arguments: json!({"channel": "visible-argument"}),
                extensions: Default::default(),
            },
        );
        results.push(ModelContent::ToolResult {
            call_id: other,
            result: json!({"text": "board-温度=new", "shared": "same-值"}),
            is_error: false,
        });
    }
    let key = if mixed { "mixed" } else { "recall" };
    f.sessions
        .append(AgentSessionEventDraft {
            event_id: AgentSessionEventId::new(key),
            session_id: AgentSessionId::new("a"),
            run_id: f.run.clone(),
            payload: AgentSessionEvent::ToolExchangeCommitted {
                request_id: ModelRequestId::new(key),
                retained_artifacts: vec![],
                usage: None,
                assistant: ModelMessage {
                    role: ModelRole::Assistant,
                    content: calls,
                },
                tool: ModelMessage {
                    role: ModelRole::Tool,
                    content: results,
                },
            },
        })
        .await
        .unwrap()
        .record
        .session_seq
}

#[tokio::test]
async fn search_omits_the_opening_question_and_recall_copies_but_keeps_originals_readable() {
    let f = Fixture::new().await;
    let seq = append_recall_exchange(&f, false).await;
    for (i, query) in ["Keep names unchanged", "query-copy", "receipt-copy"]
        .iter()
        .enumerate()
    {
        let page = output(
            f.call(&format!("search-{i}"), json!({"query":query}), true)
                .await,
        );
        assert_eq!(page["records"], json!([]), "{query}");
        assert_eq!(page["next_after_seq"], seq);
        assert_eq!(page["complete"], true);
    }
    let list = output(f.call("list", json!({"query":""}), true).await);
    assert_eq!(list["records"][0]["session_seq"], 1);
    assert_eq!(
        list["records"].as_array().unwrap().last().unwrap()["session_seq"],
        seq
    );
    for (n, expected) in [(1, "Keep names unchanged"), (seq, "receipt-copy")] {
        let chunk = output(
            f.call(&format!("direct-{n}"), json!({"session_seq":n}), true)
                .await,
        );
        assert!(chunk["content"].as_str().unwrap().contains(expected));
    }
    f.append().await;
    let correction = output(
        f.call("later", json!({"query":"user correction"}), true)
            .await,
    );
    assert_eq!(correction["records"][0]["session_seq"], seq + 1);
    let restored = output(
        f.call("restored", json!({"query":"keep names"}), true)
            .await,
    );
    assert_eq!(restored["records"][0]["session_seq"], 1);
    let frozen = output(
        f.call(
            "frozen",
            json!({"query":"keep names", "through_seq":seq}),
            true,
        )
        .await,
    );
    assert_eq!(frozen["records"], json!([]));
}

#[tokio::test]
async fn mixed_recall_exchanges_search_other_calls_and_locate_their_original_results_by_id() {
    let f = Fixture::new().await;
    let seq = append_recall_exchange(&f, true).await;
    let end = append_recall_exchange(&f, false).await;
    let page = output(
        f.call("mixed-first", json!({"query":"BOARD-温度","limit":1}), true)
            .await,
    );
    assert_eq!(page["records"][0]["session_seq"], seq);
    assert_eq!(page["next_after_seq"], end);
    assert_eq!(page["complete"], true);
    let preview = page["records"][0]["preview"].as_str().unwrap();
    assert!(preview.contains("board-温度=new") && !preview.contains("board-温度=old"));
    assert_eq!(page["records"][0]["truncated"], true);
    let offset = page["records"][0]["match_offset"].as_u64().unwrap();
    let chunk = output(
        f.call(
            "mixed-direct",
            json!({"session_seq":seq, "offset":offset}),
            true,
        )
        .await,
    );
    assert!(chunk["content"]
        .as_str()
        .unwrap()
        .starts_with("board-温度=new"));
    let args = output(
        f.call("other-args", json!({"query":"visible-argument"}), true)
            .await,
    );
    assert_eq!(args["records"][0]["session_seq"], seq);
    let identical = output(
        f.call("same-content", json!({"query":"same-值"}), true)
            .await,
    );
    let original = f
        .sessions
        .load_session(&AgentSessionId::new("a"))
        .await
        .unwrap();
    let canonical = serde_jcs::to_string(&original[(seq - 1) as usize]).unwrap();
    assert_eq!(canonical.matches("same-值").count(), 2);
    assert_eq!(
        identical["records"][0]["match_offset"],
        canonical.rfind("same-值").unwrap()
    );
    for query in ["query-copy", "receipt-copy"] {
        let hidden = output(
            f.call(query, json!({"query":query,"through_seq":end}), true)
                .await,
        );
        assert_eq!(hidden["records"], json!([]));
    }
}
