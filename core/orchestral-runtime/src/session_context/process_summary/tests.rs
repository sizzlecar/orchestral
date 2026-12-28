use super::super::*;
use orchestral_core::model_protocol::ModelToolCallId;
use serde_json::{json, Value};

fn group(seq: u64, name: &str, result: Value) -> SessionCompactionGroup {
    let call_id = ModelToolCallId::new(format!("call-{seq}"));
    SessionCompactionGroup {
        source: single_range(seq),
        messages: vec![
            ModelMessage {
                role: ModelRole::Assistant,
                content: vec![ModelContent::ToolCall {
                    call_id: call_id.clone(),
                    name: name.into(),
                    arguments: if name == "write_stdin" {
                        json!({"session_id": 45, "chars": ""})
                    } else {
                        json!({"cmd":"run checks"})
                    },
                    extensions: Default::default(),
                }],
            },
            ModelMessage {
                role: ModelRole::Tool,
                content: vec![ModelContent::ToolResult {
                    call_id,
                    result,
                    is_error: false,
                }],
            },
        ],
    }
}

async fn summarize(groups: Vec<SessionCompactionGroup>, budget: usize) -> String {
    let summary = DeterministicExtractiveSessionSummarizer::new(budget)
        .unwrap()
        .summarize(SessionCompactionInput {
            session_id: AgentSessionId::new("process"),
            source: SessionSourceRange {
                first_session_seq: 1,
                last_session_seq: groups.last().unwrap().source.last_session_seq,
            },
            groups,
            focus_messages: vec![ModelMessage::text(ModelRole::User, "inspect parser")],
        })
        .await
        .unwrap();
    let ModelContent::Text { text } = &summary.content[0] else {
        panic!("text summary expected");
    };
    assert!(text.chars().count() <= budget);
    text.clone()
}

#[tokio::test]
async fn nonzero_exit_survives_bounded_compaction_without_success_label() {
    for budget in [256, 512, 2048] {
        let failure = group(
            1,
            "exec_command",
            json!({
                "alive":false, "exit_code":17, "stdout":"ok\n".repeat(5000),
                "stderr":"unavailable".repeat(500), "truncated":false
            }),
        );
        let text = summarize(vec![failure], budget).await;
        assert!(text.contains("exit_code=17"), "{text}");
        assert!(!text.contains("status=succeeded"), "{text}");
    }
}

#[test]
fn process_metadata_is_distinct_from_tool_status_in_both_transcripts() {
    for (name, result, expected) in [
        (
            "exec_command",
            json!({"stdout":"exit_code=5","stderr":"","exit_code":0}),
            "exit_code=0",
        ),
        (
            "exec_command",
            json!({"stdout":"","stderr":"","alive":true,"session_id":45}),
            "running session_id=45",
        ),
        (
            "write_stdin",
            json!({"stdout":"all good","stderr":"","alive":false,"exit_code":9}),
            "exit_code=9",
        ),
        (
            "write_stdin",
            json!({"stdout":"","stderr":"exit_code=0","alive":false}),
            "process=unknown",
        ),
        (
            "exec_command",
            json!({"stdout":"","stderr":"","alive":true,"session_id":45,"exit_code":0}),
            "process=unknown",
        ),
        (
            "exec_command",
            json!({"stdout":"","stderr":"","alive":false,"exit_code":null}),
            "process=unknown",
        ),
        (
            "exec_command",
            json!({"kind":"artifact","preview":"exit_code=0"}),
            "process=unknown",
        ),
    ] {
        let exchange = group(1, name, result);
        for rendered in [
            render_compaction_group(&exchange).unwrap(),
            compact_tool_observation(&exchange, &process_summary::Processes::collect(&exchange))
                .unwrap()
                .unwrap()
                .1,
        ] {
            assert!(rendered.contains(expected), "{rendered}");
            assert!(!rendered.contains("status=succeeded"), "{rendered}");
        }
    }
}

#[test]
fn process_metadata_requires_a_matching_builtin_and_successful_tool_dispatch() {
    let shape = json!({"alive":false, "stdout":"", "stderr":"", "exit_code":8});
    let mcp = group(1, "mcp__host__exec_command", shape.clone());
    let mut unrelated = group(1, "exec_command", shape.clone());
    let ModelContent::ToolResult { call_id, .. } = &mut unrelated.messages[1].content[0] else {
        unreachable!()
    };
    *call_id = ModelToolCallId::new("other");
    let mut rejected = group(1, "exec_command", shape);
    let ModelContent::ToolResult { is_error, .. } = &mut rejected.messages[1].content[0] else {
        unreachable!()
    };
    *is_error = true;
    for (exchange, status) in [
        (mcp, "succeeded"),
        (unrelated, "succeeded"),
        (rejected, "failed"),
    ] {
        for rendered in [
            render_compaction_group(&exchange).unwrap(),
            compact_tool_observation(&exchange, &process_summary::Processes::collect(&exchange))
                .unwrap()
                .unwrap()
                .1,
        ] {
            assert!(!rendered.contains("exit_code=8"), "{rendered}");
            assert!(rendered.contains(&format!("status={status}")), "{rendered}");
        }
    }
}

#[tokio::test]
async fn a_nonzero_exit_is_not_filtered_out_by_later_relevant_reads() {
    let mut groups = vec![group(
        1,
        "exec_command",
        json!({
            "alive":false, "exit_code":3,"stdout":"","stderr":"problem".repeat(500)
        }),
    )];
    for seq in 2..=12 {
        groups.push(group(
            seq,
            "inspect",
            json!({"path":format!("parser{seq}"), "content":"parser".repeat(500)}),
        ));
        let ModelContent::ToolCall { arguments, .. } =
            &mut groups.last_mut().unwrap().messages[0].content[0]
        else {
            unreachable!()
        };
        *arguments = json!({"path":format!("parser{seq}")});
    }
    let text = summarize(groups, 4096).await;
    assert!(text.contains("exit_code=3"), "{text}");
}

#[tokio::test]
async fn compact_batch_indexes_failures_by_call_order_even_when_results_are_reversed() {
    let mut batch = group(
        1,
        "exec_command",
        json!({"stdout":"ok".repeat(4000), "stderr":"", "exit_code":0}),
    );
    let mut followup = group(
        2,
        "write_stdin",
        json!({"stdout":"", "stderr":"", "alive":false, "exit_code":7}),
    );
    batch.messages[0]
        .content
        .append(&mut followup.messages[0].content);
    batch.messages[1]
        .content
        .insert(0, followup.messages[1].content.pop().unwrap());
    let receipt = compact_tool_observation(&batch, &process_summary::Processes::collect(&batch))
        .unwrap()
        .unwrap()
        .1;
    assert!(receipt.contains("exit_code=7 call=2"), "{receipt}");
    assert!(receipt.contains("exit_code=0 call=1"), "{receipt}");
    let text = summarize(vec![batch], 256).await;
    assert!(text.contains("exit_code=7"), "{text}");
}

#[test]
fn bounded_process_index_keeps_recent_results_whole_and_ordered() {
    let groups: Vec<_> = (1..=12)
        .map(|n| {
            group(
                n,
                "exec_command",
                json!({
                    "alive":false, "exit_code":n, "stdout":"", "stderr":""
                }),
            )
        })
        .collect();
    for budget in 0..800 {
        let text = process_summary::recent_receipts(&groups, budget);
        assert!(text.len() <= budget);
        if text.is_empty() {
            continue;
        }
        let lines: Vec<_> = text
            .lines()
            .filter(|line| line.starts_with("process "))
            .collect();
        if lines.len() < groups.len() {
            assert!(text.contains("observations omitted"));
        }
        for (line, seq) in lines.into_iter().rev().zip((1..=12).rev()) {
            assert_eq!(
                line,
                format!("process exit_code={seq} call=1 session_seq={seq}..{seq}")
            );
        }
        assert!(!text.contains("call_id="));
        if budget >= 128 {
            assert!(text.contains("session_seq=12..12"));
        }
    }
}

#[tokio::test]
async fn read_heavy_extractive_summaries_retain_process_facts_with_their_source() {
    for (name, result, fact) in [
        (
            "exec_command",
            json!({"alive":false,"exit_code":101,"stdout":"","stderr":"error"}),
            "process exit_code=101",
        ),
        (
            "write_stdin",
            json!({"exit_code":0,"stdout":"done","stderr":""}),
            "process exit_code=0",
        ),
        (
            "exec_command",
            json!({"alive":true,"session_id":45,"stdout":"","stderr":""}),
            "process running session_id=45",
        ),
        (
            "exec_command",
            json!({"kind":"artifact","summary":"exit_code=0"}),
            "process=unknown",
        ),
    ] {
        let mut groups = vec![group(1, name, result)];
        for seq in 2..=9 {
            let path = format!("module-{seq}.rs");
            let mut page = group(
                seq,
                "file_read",
                json!({
                    "workspace":"/workspace","path":path,"revision":"r1",
                    "start_line":1,"end_line":1,"next_offset":2,
                    "content":"parser ".repeat(900),"eof":true,"truncated":false,
                    "truncation_reasons":[],"truncated_line_numbers":[],
                }),
            );
            let ModelContent::ToolCall { arguments, .. } = &mut page.messages[0].content[0] else {
                unreachable!()
            };
            *arguments = json!({"path":path});
            groups.push(page);
        }
        let summary = summarize(groups, 2048).await;
        let receipt = format!("{fact} call=1 session_seq=1..1");
        assert!(summary.lines().any(|line| line == receipt), "{summary}");
        assert!(summary.contains("file_inspections_v1"), "{summary}");
    }
}
