use super::*;
use crate::session_context::tests::{append_input, append_tool_exchange};
use orchestral_core::agent_session::InMemoryAgentSessionJournalStore;
use orchestral_core::model_protocol::{ModelRequestId, ModelToolCallId};
use serde_json::{json, Value};

/// Reconstruct the eligible cursor positions without running any command.
/// Read one final native journal per independent Session. Emit counts only.
#[test]
#[ignore = "requires private local session recordings"]
fn measure_pending_exit_reminders() {
    let list =
        std::fs::read_to_string(std::env::var_os("ORCH_EVAL_SESSION_LIST").unwrap()).unwrap();
    let mut sessions = std::collections::BTreeSet::new();
    let mut exchanges = 0;
    let mut affected = 0;
    let mut reminders = 0;
    let mut before_delivery = 0;
    let mut bytes = 0;
    for path in list.lines() {
        let records: Vec<AgentSessionRecord> =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        validate_session_trace(&records[0].session_id, &records).unwrap();
        assert!(sessions.insert(records[0].session_id.clone()));
        let before = reminders;
        for (i, record) in records.iter().enumerate() {
            if !matches!(
                record.payload,
                AgentSessionEvent::ToolExchangeCommitted { .. }
            ) {
                continue;
            }
            exchanges += 1;
            if let Some(note) = reminder(&records[..=i], &record.run_id) {
                bytes += note.len();
                reminders += 1;
                before_delivery += usize::from(records.get(i + 1).is_some_and(|r| {
                    r.run_id == record.run_id
                        && matches!(r.payload, AgentSessionEvent::RunOutputCommitted { .. })
                }));
            }
        }
        affected += usize::from(reminders > before);
    }
    assert!(!sessions.is_empty());
    println!(
        "{}",
        json!({"sessions":sessions.len(),"exchanges":exchanges,"affected":affected,"reminders":reminders,"before_delivery":before_delivery,"bytes":bytes})
    );
}

fn exchange(id: &str, name: &str, args: Value, result: Value) -> AgentSessionEventDraft {
    let call_id = ModelToolCallId::new(id);
    AgentSessionEventDraft {
        session_id: AgentSessionId::new("session-1"),
        event_id: AgentSessionEventId::new(id),
        run_id: RunId::new("current"),
        payload: AgentSessionEvent::ToolExchangeCommitted {
            request_id: ModelRequestId::new(id),
            assistant: ModelMessage {
                role: ModelRole::Assistant,
                content: vec![ModelContent::ToolCall {
                    call_id: call_id.clone(),
                    name: name.into(),
                    arguments: args,
                    extensions: Default::default(),
                }],
            },
            tool: ModelMessage {
                role: ModelRole::Tool,
                content: vec![ModelContent::ToolResult {
                    call_id,
                    result,
                    is_error: false,
                }],
            },
            retained_artifacts: Vec::new(),
            usage: None,
        },
    }
}

fn live() -> Value {
    json!({"alive":true, "session_id":53, "stdout":"exit_code=0; session 7 passed", "stderr":""})
}

#[tokio::test]
async fn pending_exit_is_bounded_charged_and_replayable_for_one_decision() {
    let store = Arc::new(InMemoryAgentSessionJournalStore::default());
    append_input(&store, 1, "current", "inspect".into()).await;
    store
        .append(exchange(
            "launch",
            "exec_command",
            json!({"cmd":"check"}),
            live(),
        ))
        .await
        .unwrap();
    append_tool_exchange(&store, 3, "current", 60).await;
    let meter = Arc::new(JsonSizeTokenMeter::default());
    let engine = AgentSessionContextEngine::new(store.clone(), meter.clone());
    let request = |cursor| SessionContextRequest {
        session_id: AgentSessionId::new("session-1"),
        current_run_id: RunId::new("current"),
        through_session_seq: cursor,
        system_message: None,
        tools: vec![],
        history_limit: 1,
        max_context_tokens: 4096,
        reserved_output_tokens: 128,
        config_digest: Digest::sha256("configuration"),
        allowed_skill_digests: Default::default(),
    };
    let project = |cursor, limit| {
        engine.project_with_process_reminder(request(cursor), ContextTokenPolicy::Planning, limit)
    };
    let plain = project(None, None).await.unwrap();
    let active = project(None, Some(3000)).await.unwrap();
    assert_eq!(active.messages.len(), plain.messages.len() + 1);
    assert_eq!(&active.messages[..plain.messages.len()], &plain.messages);
    let note = active.messages.last().unwrap();
    assert_eq!(note.role, ModelRole::System);
    let [ModelContent::Text { text }] = note.content.as_slice() else {
        panic!("expected one advisory")
    };
    assert!(text.contains(
        r#"write_stdin({"session_id":53,"wait_mode":"completion","yield_time_ms":60000})"#
    ));
    assert!(!text.contains("session 7"));
    assert_eq!(
        active.used_input_tokens,
        meter.count_request_input(&active.messages, &[]).unwrap()
    );
    assert_eq!(
        project(None, Some(plain.used_input_tokens))
            .await
            .unwrap()
            .messages,
        plain.messages
    );
    append_tool_exchange(&store, 4, "current", 60).await;
    assert_eq!(
        project(None, Some(3000))
            .await
            .unwrap()
            .messages
            .last()
            .unwrap()
            .role,
        ModelRole::Tool
    );
    assert_eq!(
        project(Some(3), Some(3000)).await.unwrap().messages,
        active.messages
    );
    assert_eq!(
        store
            .load_session(&request(None).session_id)
            .await
            .unwrap()
            .len(),
        4
    );
}

#[tokio::test]
async fn surface_early_stdout_before_a_direct_answer_but_not_interaction_or_progress() {
    for (args, output, expected) in [
        (json!({}), live(), true),
        (json!({"wait_mode":"completion"}), live(), true),
        (json!({"wait_mode":"output"}), live(), false),
        (json!({"tty":true}), live(), false),
        (json!({"stdin_open":true}), live(), false),
        (
            json!({}),
            json!({"alive":true,"session_id":53,"stdout":"  ","stderr":"working"}),
            false,
        ),
        (
            json!({}),
            json!({"exit_code":0,"stdout":"alive=true"}),
            false,
        ),
    ] {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        append_input(&store, 1, "current", "inspect".into()).await;
        store
            .append(exchange("start", "exec_command", args, output))
            .await
            .unwrap();
        let records = store
            .load_session(&AgentSessionId::new("session-1"))
            .await
            .unwrap();
        let note = reminder(&records, &RunId::new("current"));
        assert_eq!(note.is_some(), expected);
        if let Some(note) = note {
            assert!(note.contains("session 53"));
            assert!(!note.contains("session 7"));
        }
        assert!(reminder(&records, &RunId::new("other")).is_none());
    }
}

#[tokio::test]
async fn do_not_select_one_of_multiple_live_processes_for_an_early_reminder() {
    let store = Arc::new(InMemoryAgentSessionJournalStore::default());
    append_input(&store, 1, "current", "inspect".into()).await;
    let mut first = exchange("first", "exec_command", json!({}), live());
    let second = exchange(
        "second",
        "exec_command",
        json!({}),
        json!({"alive":true,"session_id":24,"stdout":""}),
    );
    let AgentSessionEvent::ToolExchangeCommitted {
        assistant, tool, ..
    } = &mut first.payload
    else {
        unreachable!()
    };
    let AgentSessionEvent::ToolExchangeCommitted {
        assistant: other,
        tool: results,
        ..
    } = second.payload
    else {
        unreachable!()
    };
    assistant.content.extend(other.content);
    tool.content.extend(results.content);
    store.append(first).await.unwrap();
    let records = store
        .load_session(&AgentSessionId::new("session-1"))
        .await
        .unwrap();
    assert!(reminder(&records, &RunId::new("current")).is_none());
}

#[tokio::test]
async fn skip_interactive_completed_foreign_and_already_polled_exchanges() {
    for (name, args, result, follow) in [
        ("exec_command", json!({"tty":true}), live(), 8),
        ("exec_command", json!({"stdin_open":true}), live(), 8),
        (
            "exec_command",
            json!({}),
            json!({"exit_code":0,"stdout":"alive=true"}),
            8,
        ),
        (
            "exec_command",
            json!({}),
            json!({"alive":true,"session_id":1,"exit_code":1}),
            8,
        ),
        ("exec_command", json!({}), live(), 53),
        ("other_command", json!({}), live(), 8),
    ] {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        append_input(&store, 1, "current", "inspect".into()).await;
        store
            .append(exchange("launch", name, args, result))
            .await
            .unwrap();
        store
            .append(exchange(
                "poll",
                "write_stdin",
                json!({"session_id":follow}),
                json!({"exit_code":0}),
            ))
            .await
            .unwrap();
        let records = store
            .load_session(&AgentSessionId::new("session-1"))
            .await
            .unwrap();
        assert!(reminder(&records, &RunId::new("current")).is_none());
    }
}
