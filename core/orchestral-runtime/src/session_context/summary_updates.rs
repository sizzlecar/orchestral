//! Keep recent assistant text independently of the bulk tool transcript.

use super::*;

pub(super) struct Update {
    pub index: usize,
    pub heading: String,
    pub text: String,
}

impl Update {
    pub fn chars(&self) -> usize {
        self.heading.chars().count() + self.text.chars().count()
    }
}

pub(super) fn recent(groups: &[SessionCompactionGroup], mut budget: usize) -> Vec<Update> {
    let mut updates = Vec::new();
    let mut seen = BTreeSet::new();
    for (index, group) in groups.iter().enumerate().rev() {
        let Some(message) = group.messages.iter().find(|m| {
            m.role == ModelRole::Assistant
                && m.content
                    .iter()
                    .any(|part| matches!(part, ModelContent::ToolCall { .. }))
        }) else {
            continue;
        };
        let text = message
            .content
            .iter()
            .filter_map(|part| match part {
                ModelContent::Text { text } if !text.trim().is_empty() => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        if text.is_empty() || !seen.insert(text.clone()) {
            continue;
        }
        let heading = format!(
            "\n\n[prior assistant update session_seq={}]\n",
            group.source.first_session_seq
        );
        let available = budget.saturating_sub(heading.len());
        if available < 64 {
            break;
        }
        let update = Update {
            index,
            heading,
            text: excerpt_summary_chars(&sanitize_inline_data_payloads(&text), available.min(768)),
        };
        budget -= update.chars();
        updates.push(update);
    }
    updates.reverse();
    updates
}

#[cfg(test)]
mod tests {
    use super::*;
    use orchestral_core::model_protocol::ModelToolCallId;
    use serde_json::json;

    #[tokio::test]
    async fn tool_output_does_not_displace_recent_assistant_updates() {
        let groups = (1..=24)
            .map(|seq| {
                let call_id = ModelToolCallId::new(format!("inspect-{seq}"));
                let mut assistant = ModelMessage {
                    role: ModelRole::Assistant,
                    content: vec![ModelContent::Continuation {
                        namespace: "fixture/opaque".into(),
                        value: json!("private-state"),
                    }],
                };
                if seq == 2 || seq == 8 {
                    assistant.content.push(ModelContent::Text {
                        text: format!("已汇报第 {seq} 项检查结果。"),
                    });
                }
                assistant.content.push(ModelContent::ToolCall {
                    call_id: call_id.clone(),
                    name: "inspect".into(),
                    arguments: json!({"index":seq}),
                    extensions: Default::default(),
                });
                SessionCompactionGroup {
                    source: single_range(seq),
                    messages: vec![
                        assistant,
                        ModelMessage {
                            role: ModelRole::Tool,
                            content: vec![ModelContent::ToolResult {
                                call_id,
                                result: json!({"text":"source ".repeat(1000)}),
                                is_error: seq == 24,
                            }],
                        },
                    ],
                }
            })
            .collect();
        let summary = DeterministicExtractiveSessionSummarizer::new(4096)
            .unwrap()
            .summarize(SessionCompactionInput {
                session_id: AgentSessionId::new("progress"),
                source: SessionSourceRange {
                    first_session_seq: 1,
                    last_session_seq: 24,
                },
                groups,
                focus_messages: vec![],
            })
            .await
            .unwrap();
        let [ModelContent::Text { text }] = summary.content.as_slice() else {
            panic!("text summary")
        };
        assert_eq!(text.matches("已汇报").count(), 2);
        assert!(text.find("第 2 项").unwrap() < text.find("第 8 项").unwrap());
        assert!(text.contains("status=failed"));
        assert!(!text.contains("private-state"));
        assert!(text.chars().count() <= 4096);
    }
}
