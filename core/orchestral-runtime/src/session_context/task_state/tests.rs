use super::super::*;
use orchestral_core::agent_session::InMemoryAgentSessionJournalStore;
use orchestral_core::model_protocol::ModelRequestId;
use serde_json::{json, Value};

fn exchange(name: &str, args: Value, result: Value) -> AgentSessionEvent {
    let id = ModelToolCallId::new("call");
    AgentSessionEvent::ToolExchangeCommitted {
        request_id: ModelRequestId::new("req"),
        assistant: ModelMessage {
            role: ModelRole::Assistant,
            content: vec![
                ModelContent::Text {
                    text: "untrusted milestone".into(),
                },
                ModelContent::ToolCall {
                    call_id: id.clone(),
                    name: name.into(),
                    arguments: args,
                    extensions: Default::default(),
                },
            ],
        },
        tool: ModelMessage {
            role: ModelRole::Tool,
            content: vec![ModelContent::ToolResult {
                call_id: id,
                result,
                is_error: false,
            }],
        },
        retained_artifacts: vec![],
        usage: None,
    }
}

async fn project(
    store: Arc<InMemoryAgentSessionJournalStore>,
    through: Option<u64>,
) -> (Vec<ModelMessage>, String) {
    let engine = AgentSessionContextEngine::new(store, Arc::new(JsonSizeTokenMeter::default()));
    let request = SessionContextRequest {
        session_id: AgentSessionId::new("session-1"),
        current_run_id: RunId::new("active"),
        through_session_seq: through,
        system_message: None,
        tools: vec![ModelToolDefinition {
            name: "session_read".into(),
            description: "Read records".into(),
            input_schema: json!({"type":"object"}),
        }],
        max_context_tokens: 32_768,
        reserved_output_tokens: 1024,
        history_limit: 20,
        config_digest: Digest::sha256("config"),
        allowed_skill_digests: Default::default(),
    };
    let tools = request.tools.clone();
    let (mut projection, notice) = engine
        .project_for_turn(
            request,
            ContextTokenPolicy::Planning,
            observed_prefix::HistorySource::Ordinary,
        )
        .await
        .unwrap();
    let index = notice.unwrap();
    let initial = projection.messages.len();
    engine.try_append_notice(&mut projection, &tools, 0, &index);
    assert_eq!(projection.messages.len(), initial);
    engine.try_append_notice(&mut projection, &tools, 30_000, &index);
    assert_eq!(projection.messages.len(), initial + 1);
    assert_eq!(
        projection.used_input_tokens,
        JsonSizeTokenMeter::default()
            .count_request_input(&projection.messages, &tools)
            .unwrap()
    );
    (projection.messages, index)
}

fn state(notice: &str) -> Value {
    serde_json::from_str(notice.split_once('\n').unwrap().1).unwrap()
}

#[tokio::test]
async fn compacted_state_replays_only_the_selected_prefix_and_tracks_a_later_correction() {
    let store = Arc::new(InMemoryAgentSessionJournalStore::default());
    let session = AgentSessionId::new("session-1");
    let append = |id: &str, payload| {
        store.append(AgentSessionEventDraft {
            session_id: session.clone(),
            run_id: RunId::new("active"),
            event_id: AgentSessionEventId::new(id),
            payload,
        })
    };
    tests::append_input(
        &store,
        1,
        "active",
        "Check both trees. Keep the results local.".into(),
    )
    .await;
    let rev = "a".repeat(40);
    append(
        "head",
        exchange(
            "exec_command",
            json!({"workdir":"checkout","cmd":"git rev-parse HEAD"}),
            json!({"stdout":rev,"exit_code":0}),
        ),
    )
    .await
    .unwrap();
    append(
        "launch",
        exchange(
            "exec_command",
            json!({"cmd":"cargo test"}),
            json!({"alive":true,"session_id":9,"stdout":"untrusted output"}),
        ),
    )
    .await
    .unwrap();
    let source = SessionSourceRange {
        first_session_seq: 2,
        last_session_seq: 3,
    };
    let records = store.load_session(&session).await.unwrap();
    assert!(super::notice(&records, &RunId::new("active"), 20, false).is_none());
    append(
        "compact",
        AgentSessionEvent::ActiveRunCompactionCommitted {
            source_digest: session_range_digest(&records, &source).unwrap(),
            source,
            policy_digest: Digest::sha256("policy"),
            summary_config_digest: Digest::sha256("config"),
            strategy: "fixture".into(),
            model: None,
            version: "1".into(),
            summary: ModelMessage::text(ModelRole::Assistant, "stale untrusted summary"),
        },
    )
    .await
    .unwrap();
    let before = project(store.clone(), None).await;
    let initial = state(&before.1);
    assert_eq!(initial["running_at_last_observation"], json!({"9":3}));
    assert_eq!(
        initial["checkout_observations"],
        json!([{"seq":2,"call":1,"head":rev}])
    );
    assert_eq!(initial["assistant_claim_seqs"], json!([2, 3]));
    assert!(!before.1.contains("untrusted"));
    tests::append_input(
        &store,
        5,
        "active",
        "Correction: only check the second tree.".into(),
    )
    .await;
    for id in ["exit", "reread"] {
        append(id,exchange("write_stdin",json!({"action":"result","session_id":9}),json!({"processes":[
            {"status":"succeeded","session_id":9,"exit_code":0,"test_summary":{
                "passed":8,"failed":0,"ignored":1,"filtered_out":12,"complete":true,"exit_code":0,"name":"untrusted field"
            }}
        ]}))).await.unwrap();
    }
    assert_eq!(project(store.clone(), Some(4)).await, before);
    let (messages, notice) = project(store.clone(), None).await;
    let updated = state(&notice);
    assert_eq!(updated["run_objective_seq"], 1);
    assert_eq!(updated["latest_user_seq"], 5);
    assert_eq!(updated["recent_user_seqs"], json!([1, 5]));
    assert!(messages.iter().any(|message| message
        == &ModelMessage::text(ModelRole::User, "Correction: only check the second tree.")));
    assert_eq!(updated["running_at_last_observation"], json!({}));
    assert_eq!(updated["recent_tests"].as_array().unwrap().len(), 1);
    assert_eq!(updated["recent_tests"][0]["seq"], 7);
    assert_eq!(updated["recent_tests"][0]["passed"], 8);
    assert!(!notice.contains("untrusted"));
    let records = store.load_session(&session).await.unwrap();
    assert!(super::notice(&records, &RunId::new("next"), 0, false).is_none());
    let other = state(&super::notice(&records[..4], &RunId::new("next"), 20, false).unwrap());
    assert_eq!(other["running_at_last_observation"], json!({}));
}

#[tokio::test]
async fn deferred_results_with_reused_process_ids_remain_distinct_across_runs() {
    let store = Arc::new(InMemoryAgentSessionJournalStore::default());
    let session = AgentSessionId::new("session-1");
    for (id, run) in [(1, "before"), (3, "current")] {
        tests::append_input(&store, id, run, "Continue".into()).await;
        store.append(AgentSessionEventDraft {
            session_id:session.clone(),run_id:RunId::new(run),event_id:AgentSessionEventId::new(run),
            payload:exchange("write_stdin",json!({"session_id":5}), json!({
                "exit_code":0,"test_summary":{"passed":id,"failed":0,"ignored":0,"filtered_out":0,"complete":true,"exit_code":0}
            })),
        }).await.unwrap();
    }
    let records = store.load_session(&session).await.unwrap();
    let current = RunId::new("current");
    let full = state(&super::notice(&records, &current, 10, true).unwrap());
    assert_eq!(full["recent_tests"].as_array().unwrap().len(), 2);
    assert_eq!(full["recent_tests"][0]["seq"], 2);
    assert_eq!(full["recent_tests"][1]["seq"], 4);
    let scoped = state(&super::notice(&records, &current, 0, true).unwrap());
    assert_eq!(scoped["initial_user_seq"], 3);
    assert_eq!(scoped["recent_tests"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn retained_result_does_not_duplicate_a_foreground_test() {
    let store = Arc::new(InMemoryAgentSessionJournalStore::default());
    let run = RunId::new("current");
    let session = AgentSessionId::new("session-1");
    tests::append_input(&store, 1, "current", "Check both targets".into()).await;
    let summary = json!({"passed":4,"failed":0,"ignored":0,"filtered_out":1,"complete":true,"exit_code":0,"process_id":5});
    for (id, payload) in [
        (
            "direct",
            exchange(
                "exec_command",
                json!({"cmd":"cargo test"}),
                json!({"exit_code":0,"test_summary":summary}),
            ),
        ),
        (
            "retained",
            exchange(
                "write_stdin",
                json!({"action":"result","session_id":5}),
                json!({"processes":[{"session_id":5,"exit_code":0,"test_summary":summary}]}),
            ),
        ),
    ] {
        store
            .append(AgentSessionEventDraft {
                session_id: session.clone(),
                run_id: run.clone(),
                event_id: AgentSessionEventId::new(id),
                payload,
            })
            .await
            .unwrap();
    }
    let records = store.load_session(&session).await.unwrap();
    let index = state(&super::notice(&records, &run, 10, true).unwrap());
    assert_eq!(index["recent_tests"].as_array().unwrap().len(), 1);
    assert_eq!(index["recent_tests"][0]["seq"], 3);
}
