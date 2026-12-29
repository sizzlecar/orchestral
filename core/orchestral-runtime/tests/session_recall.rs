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
        Self::with_inline_limit(None).await
    }

    async fn with_inline_limit(limit: Option<u64>) -> Self {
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
                Arc::new(
                    GuardedSessionReadExecutor::new(runs, sessions.clone())
                        .with_inline_output_limit(limit),
                ),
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

#[tokio::test]
async fn explicit_recall_can_read_the_whole_field_when_the_encoded_chunk_fits() {
    let f = Fixture::new().await;
    let page = output(
        f.call(
            "whole-field",
            json!({"session_seq":1,
        "json_pointer":"/payload/message/content/0/text","max_bytes":4096}),
            true,
        )
        .await,
    );
    assert!(serde_jcs::to_vec(&page).unwrap().len() <= 4096);
    let chunk: SessionReadChunk = serde_json::from_value(page).unwrap();
    assert_eq!(chunk.next_offset, chunk.total_bytes);
    assert!(chunk.complete);
    assert_eq!(
        serde_json::from_str::<String>(&chunk.content).unwrap(),
        "Keep names unchanged. 中文🙂".repeat(60)
    );
}

#[tokio::test]
async fn recall_fits_the_longest_escaped_utf8_prefix_and_can_reassemble_it() {
    let mut f = Fixture::new().await;
    let text = "\"🌍\\\n中".repeat(220);
    let record = f
        .sessions
        .append(AgentSessionEventDraft {
            event_id: AgentSessionEventId::new("escaped"),
            session_id: AgentSessionId::new("a"),
            run_id: f.run.clone(),
            payload: AgentSessionEvent::RunInputCommitted {
                message: ModelMessage::text(ModelRole::User, &text),
            },
        })
        .await
        .unwrap()
        .record;
    let encoded = serde_jcs::to_string(&text).unwrap();
    let limit = 1200;
    f.bounds.max_output_bytes = Some(limit as u64);
    let mut assembled = String::new();
    loop {
        let start = assembled.len();
        let page = output(
            f.call(
                &format!("escaped-{start}"),
                json!({
                    "session_seq":record.session_seq, "offset":start, "max_bytes":8192,
                    "json_pointer":"/payload/message/content/0/text"
                }),
                true,
            )
            .await,
        );
        assert!(serde_jcs::to_vec(&page).unwrap().len() <= limit);
        let mut chunk: SessionReadChunk = serde_json::from_value(page).unwrap();
        assert_eq!(chunk.offset, start as u64);
        assembled.push_str(&chunk.content);
        assert_eq!(chunk.next_offset, assembled.len() as u64);
        if chunk.complete {
            break;
        }
        assert!(assembled.len() > start);
        let ch = encoded[assembled.len()..].chars().next().unwrap();
        chunk.content.push(ch);
        chunk.next_offset += ch.len_utf8() as u64;
        chunk.complete = chunk.next_offset == chunk.total_bytes;
        assert!(serde_jcs::to_vec(&chunk).unwrap().len() > limit);
    }
    assert_eq!(assembled, encoded);
}

#[tokio::test]
async fn recall_obeys_the_inline_budget_and_rejects_a_nonprogressing_chunk() {
    let f = Fixture::with_inline_limit(Some(640)).await;
    let page = output(
        f.call(
            "read-inline",
            json!({"session_seq":1,"max_bytes": 10_000}),
            true,
        )
        .await,
    );
    assert!(serde_jcs::to_vec(&page).unwrap().len() <= 640);
    let first: SessionReadChunk = serde_json::from_value(page).unwrap();
    assert!(!first.complete && first.next_offset > 0);
    let eof = output(
        f.call(
            "read-eof",
            json!({"session_seq":1,"offset":first.total_bytes}),
            true,
        )
        .await,
    );
    assert_eq!(eof["content"], "");
    assert_eq!(eof["complete"], true);
    let tiny = Fixture::with_inline_limit(Some(16)).await;
    let result = tiny.call("no-space", json!({"session_seq":1}), true).await;
    assert!(matches!(
        result,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { .. },
            ..
        }
    ));
}

#[tokio::test]
async fn recall_only_shows_the_host_verdict_for_withheld_drafts() {
    use orchestral_core::agent_protocol::wire::Digest;

    let f = Fixture::new().await;
    let session = AgentSessionId::new("a");
    let issue = "verification_failed";
    let draft = "unchecked answer 竣工";
    let record = f
        .sessions
        .append(AgentSessionEventDraft {
            event_id: AgentSessionEventId::new("withheld"),
            session_id: session.clone(),
            run_id: f.run.clone(),
            payload: AgentSessionEvent::RunOutputUnverified {
                request_id: ModelRequestId::new("draft-request"),
                message: ModelMessage {
                    role: ModelRole::Assistant,
                    content: vec![
                        ModelContent::Text { text: draft.into() },
                        ModelContent::Json {
                            value: json!({"report":"unchecked details"}),
                        },
                        ModelContent::Continuation {
                            namespace: "private".into(),
                            value: json!("unchecked native state"),
                        },
                    ],
                },
                usage: None,
                issue: issue.into(),
            },
        })
        .await
        .unwrap()
        .record;
    let before = f.sessions.load_session(&session).await.unwrap();
    let digest = Digest::sha256(serde_jcs::to_vec(&record).unwrap());
    let seq = record.session_seq;
    let search = output(
        f.call("withheld-search", json!({"query":"unchecked"}), true)
            .await,
    );
    assert_eq!(search["records"], json!([]));
    for (index, args) in [json!({}), json!({"query":issue})].into_iter().enumerate() {
        let page: SessionReadPage = serde_json::from_value(output(
            f.call(&format!("verdict-{index}"), args, true).await,
        ))
        .unwrap();
        let hit = page
            .records
            .iter()
            .find(|hit| hit.session_seq == seq)
            .unwrap();
        assert_eq!(hit.digest, digest);
        assert!(hit.preview.contains(issue));
        assert!(!hit.preview.contains("unchecked"));
    }

    for (index, pointer) in [
        "",
        "/payload",
        "/payload/message",
        "/payload/message/content/0/text",
    ]
    .into_iter()
    .enumerate()
    {
        let mut args = json!({"session_seq":seq});
        if !pointer.is_empty() {
            args["json_pointer"] = json!(pointer);
        }
        let chunk: SessionReadChunk = serde_json::from_value(output(
            f.call(&format!("verdict-read-{index}"), args, true).await,
        ))
        .unwrap();
        assert_eq!(chunk.digest, digest);
        assert!(chunk.complete);
        assert!(chunk.content.contains(issue));
        assert!(chunk.content.contains("unverified draft was withheld"));
        assert!(!chunk.content.contains("unchecked"));
    }
    let old_field = f
        .call(
            "draft-details",
            json!({"session_seq":seq,"json_pointer":"/payload/message/content/1/value/report"}),
            true,
        )
        .await;
    assert!(matches!(
        old_field,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { .. },
            ..
        }
    ));
    assert_eq!(f.sessions.load_session(&session).await.unwrap(), before);
    assert!(serde_json::to_string(&record).unwrap().contains(draft));
}

impl Fixture {
    async fn exchange(&self, request: &str, calls: &[(&str, &str, Value, Value)]) -> u64 {
        let assistant = ModelMessage {
            role: ModelRole::Assistant,
            content: calls
                .iter()
                .map(|(id, name, args, _)| ModelContent::ToolCall {
                    call_id: ModelToolCallId::new(*id),
                    name: (*name).to_owned(),
                    arguments: args.clone(),
                    extensions: Default::default(),
                })
                .collect(),
        };
        let tool = ModelMessage {
            role: ModelRole::Tool,
            content: calls
                .iter()
                .map(|(id, _, _, result)| ModelContent::ToolResult {
                    call_id: ModelToolCallId::new(*id),
                    result: result.clone(),
                    is_error: false,
                })
                .collect(),
        };
        self.sessions
            .append(AgentSessionEventDraft {
                event_id: AgentSessionEventId::new(request),
                session_id: AgentSessionId::new("a"),
                run_id: self.run.clone(),
                payload: AgentSessionEvent::ToolExchangeCommitted {
                    request_id: ModelRequestId::new(request),
                    assistant,
                    tool,
                    retained_artifacts: vec![],
                    usage: None,
                },
            })
            .await
            .unwrap()
            .record
            .session_seq
    }
}

#[tokio::test]
async fn filters_follow_launch_identity_across_pages_and_ignore_recall_copies() {
    let f = Fixture::new().await;
    let launch = f
        .exchange(
            "launch",
            &[
                (
                    "suite",
                    "exec_command",
                    json!({"cmd":"cargo test"}),
                    json!({"alive":true,"session_id":42}),
                ),
                (
                    "other",
                    "exec_command",
                    json!({"cmd":"build"}),
                    json!({"alive":true,"session_id":13}),
                ),
            ],
        )
        .await;
    let receipt = f
        .exchange(
            "poll",
            &[
                (
                    "done",
                    "write_stdin",
                    json!({"session_id":42}),
                    json!({"exit_code":0,"stdout":"test result: ✓"}),
                ),
                (
                    "copy",
                    "session_read",
                    json!({"query":"Keep names unchanged"}),
                    json!({"preview":"nested copy only"}),
                ),
            ],
        )
        .await;
    f.exchange(
        "recall",
        &[(
            "again",
            "session_read",
            json!({"query":"test result"}),
            json!({"preview":"test result: ✓"}),
        )],
    )
    .await;

    let first = output(
        f.call(
            "first",
            json!({"run_id":f.run,"kind":"tool_exchange_committed","check_id":"suite","limit":1}),
            true,
        )
        .await,
    );
    assert_eq!(first["records"][0]["session_seq"], launch);
    assert_eq!(first["complete"], false);
    let second=output(f.call("next",json!({"after_seq":first["next_after_seq"],"through_seq":first["through_seq"],"check_id":"suite","tool":"write_stdin","process_id":42,"query":"test result"}),true).await);
    assert_eq!(second["records"].as_array().unwrap().len(), 1);
    let hit = &second["records"][0];
    assert_eq!(hit["session_seq"], receipt);
    assert!(!hit["preview"].as_str().unwrap().contains("nested copy"));
    let jump = output(
        f.call(
            "jump",
            json!({"session_seq":receipt,"offset":hit["match_offset"]}),
            true,
        )
        .await,
    );
    assert!(jump["content"].as_str().unwrap().starts_with("test result"));
    for (id, query) in [
        ("original", json!({"query":"Keep names unchanged"})),
        ("result", json!({"query":"test result"})),
        (
            "explicit",
            json!({"tool":"session_read","query":"nested copy"}),
        ),
    ] {
        let page = output(f.call(id, query, true).await);
        assert_eq!(page["records"].as_array().unwrap().len(), 1, "{id}");
    }
    for (id, query) in [
        ("run", json!({"run_id":"other"})),
        (
            "kind",
            json!({"kind":"run_input_committed","query":"test result"}),
        ),
        ("sibling", json!({"process_id":13,"query":"cargo test"})),
        (
            "copy-sibling",
            json!({"tool":"write_stdin","query":"nested copy"}),
        ),
        ("mismatch", json!({"check_id":"suite","process_id":13})),
    ] {
        assert_eq!(
            output(f.call(id, query, true).await)["records"],
            json!([]),
            "{id}"
        );
    }
    for (id, args) in [
        ("mixed-mode", json!({"session_seq":1,"process_id":42})),
        ("bad-kind", json!({"kind":"all_events"})),
    ] {
        assert!(!matches!(
            f.call(id, args, true).await,
            GuardedToolResult::Outcome {
                outcome: ToolOutcome::Completed { .. },
                ..
            }
        ));
    }
}

#[tokio::test]
async fn process_filter_matches_text_in_the_selected_process_only() {
    let f = Fixture::new().await;
    f.exchange(
        "inventory",
        &[(
            "status",
            "write_stdin",
            json!({"action":"list"}),
            json!({"processes":[
                {"session_id":11,"label":"first process"},
                {"session_id":22,"label":"second process"}
            ]}),
        )],
    )
    .await;
    assert_eq!(
        output(
            f.call(
                "mismatch",
                json!({"process_id":11,"query":"second process"}),
                true
            )
            .await
        )["records"],
        json!([])
    );
    let page = output(
        f.call(
            "selected",
            json!({"process_id":22,"query":"second process"}),
            true,
        )
        .await,
    );
    let preview = page["records"][0]["preview"].as_str().unwrap();
    assert!(preview.contains("second process"));
    assert!(!preview.contains("first process"));
}
