//! Presentation-only replay; no model calls, journal writes, or Tool execution.

use orchestral_core::agent_protocol::wire::{
    AgentDelivery, AgentEvent, Content, ContentBody, IncompleteReason, PartialDelivery,
};
use orchestral_core::agent_session::AgentSessionEvent;
use orchestral_core::model_protocol::{ModelContent, ModelMessage};
use orchestral_core::session_history::{SessionHistory, SessionHistoryStatus};

use super::activity::{ActivityDetail, ActivityDetailStyle, ActivityStatus};
use super::state::{TranscriptEntry, TranscriptRole};

pub(crate) fn history_entries(history: &SessionHistory) -> Vec<TranscriptEntry> {
    let mut entries = Vec::new();
    for run in &history.runs {
        let id = run.registration.run_id();
        let records = history
            .records
            .iter()
            .filter(|record| &record.run_id == id)
            .collect::<Vec<_>>();
        if !records
            .iter()
            .any(|record| matches!(record.payload, AgentSessionEvent::RunInputCommitted { .. }))
        {
            entries.push(TranscriptEntry::user(contents_text(
                &run.registration.run().spec.input,
            )));
        }
        let mut initial_input = !records
            .iter()
            .any(|record| matches!(record.payload, AgentSessionEvent::RunInputCommitted { .. }));
        let mut final_recorded = false;
        for record in records {
            let entry_id = format!("history-{}", record.event_id);
            match &record.payload {
                AgentSessionEvent::RunInputCommitted { message } => {
                    let mut entry = TranscriptEntry::user(model_text(message));
                    entry.continuation = initial_input;
                    entry.id = Some(entry_id);
                    initial_input = true;
                    entries.push(entry)
                }
                AgentSessionEvent::RunOutputCommitted { message, .. } => {
                    entries.push(TranscriptEntry::assistant(entry_id, model_text(message)));
                    final_recorded = true;
                }
                AgentSessionEvent::RunOutputUnverified { message, issue, .. } => {
                    entries.push(TranscriptEntry::error(
                        entry_id,
                        unverified_text(issue, &model_text(message)),
                    ));
                }
                AgentSessionEvent::ToolExchangeCommitted {
                    assistant, tool, ..
                } => {
                    let names = assistant
                        .content
                        .iter()
                        .filter_map(|item| match item {
                            ModelContent::ToolCall { name, .. } => Some(name.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    let failed = tool.content.iter().any(|item| {
                        matches!(item, ModelContent::ToolResult { is_error: true, .. })
                    });
                    let detail = format!("{}\n{}", model_text(assistant), model_text(tool));
                    let mut excerpt: String = detail.chars().take(2000).collect();
                    if detail.chars().count() > 2000 {
                        excerpt.push_str("\n… (full result retained in session journal)");
                    }
                    entries.push(TranscriptEntry {
                        continuation: false,
                        id: Some(entry_id),
                        role: TranscriptRole::Tool,
                        text: names,
                        tool_status: Some(if failed {
                            ActivityStatus::Failed
                        } else {
                            ActivityStatus::Succeeded
                        }),
                        tool_details: excerpt
                            .lines()
                            .map(|text| ActivityDetail {
                                text: text.to_owned(),
                                depth: 0,
                                style: ActivityDetailStyle::Context,
                            })
                            .collect(),
                    });
                }
                AgentSessionEvent::EffectUncertaintyCommitted {
                    tool_name, message, ..
                } => {
                    entries.push(TranscriptEntry::error(
                        entry_id,
                        format!("{tool_name}: effect unknown — {message}"),
                    ));
                }
                // Compaction affects model context, never the user's original transcript.
                _ => {}
            }
        }
        for record in &run.records {
            match &record.event.payload {
                AgentEvent::DeliveryCommitted { delivery } => {
                    if !final_recorded {
                        entries.push(TranscriptEntry::assistant(
                            format!("history-delivery-{id}"),
                            contents_text(std::slice::from_ref(&delivery.final_response)),
                        ));
                        final_recorded = true;
                    }
                    append_test_report_notice(&mut entries, delivery);
                }
                AgentEvent::RunFailed { failure } => entries.push(TranscriptEntry::error(
                    format!("history-failed-{id}"),
                    format!("Run failed [{}]: {}", failure.code, failure.message),
                )),
                AgentEvent::RunCancelled { reason } => {
                    entries.push(TranscriptEntry::system(format!("Run cancelled: {reason}")))
                }
                AgentEvent::RunIncomplete {
                    reason,
                    partial_delivery,
                } => {
                    if show_unverified(&mut entries, reason, partial_delivery.as_ref(), None)
                        .is_some()
                    {
                        continue;
                    }
                    if let Some(response) = partial_delivery
                        .as_ref()
                        .and_then(|delivery| delivery.response.as_ref())
                    {
                        entries.push(TranscriptEntry::assistant(
                            format!("history-partial-{id}"),
                            contents_text(std::slice::from_ref(response)),
                        ));
                    }
                    entries.push(TranscriptEntry::system(format!(
                        "Run incomplete: {reason:?}"
                    )));
                }
                _ => {}
            }
        }
        if SessionHistoryStatus::of_run(run) == SessionHistoryStatus::Unfinished {
            let mut entry = TranscriptEntry::system(format!(
                "Unfinished Run {id}; execution must be reconciled before continuing."
            ));
            entry.id = Some(format!("history-unfinished-{id}"));
            entries.push(entry);
        }
    }
    entries
}

/// Replaying a terminal snapshot after the live event must not add a second warning.
pub(super) fn append_test_report_notice(
    entries: &mut Vec<TranscriptEntry>,
    delivery: &AgentDelivery,
) {
    if !crate::agent::has_empty_test_report(delivery) {
        return;
    }
    let id = format!("empty-test-report:{}", delivery.run_id);
    if entries.iter().any(|entry| entry.id.as_ref() == Some(&id)) {
        return;
    }
    let mut entry = TranscriptEntry::system(format!(
        "Host warning · {}",
        orchestral_runtime::generic_agent::EMPTY_TEST_REPORT_NOTICE
    ));
    entry.id = Some(id);
    entries.push(entry);
}

fn unverified_text(issue: &str, text: &str) -> String {
    // A queued Steer may continue the Run after an unverified output.
    format!("Verification did not pass\n{issue}\nUnverified response\n{text}")
}

/// Generic verification attaches the last output event to the partial delivery.
/// Match its identity *and* visible text, never an earlier reply before a Steer.
/// Historical outputs share the durable event ID. Live rows use the stream ID.
pub(super) fn show_unverified(
    entries: &mut Vec<TranscriptEntry>,
    reason: &IncompleteReason,
    partial: Option<&PartialDelivery>,
    live: Option<&(String, String)>,
) -> Option<usize> {
    let IncompleteReason::ProviderEnded { reason } = reason else {
        return None;
    };
    if !reason.starts_with("verification_") {
        return None;
    }
    let partial = partial?;
    let text = contents_text(std::slice::from_ref(partial.response.as_ref()?));
    let unverified = unverified_text(reason, &text);
    let marked = format!("Run incomplete\n{unverified}");
    if let Some(event) = partial.provenance.supporting_event_ids.last() {
        let history_id = format!("history-{event}");
        let live_id = live
            .filter(|(id, _)| id == event.as_str())
            .map(|(_, id)| id.as_str());
        let recent = entries
            .iter_mut()
            .enumerate()
            .rev()
            .take_while(|(_, entry)| entry.role != TranscriptRole::User);
        for (index, entry) in recent {
            let Some(id) = entry.id.as_deref() else {
                continue;
            };
            if (id == history_id || Some(id) == live_id)
                && ((entry.role == TranscriptRole::Assistant && entry.text == text)
                    || (entry.role == TranscriptRole::Error
                        && (entry.text == unverified || entry.text == marked)))
            {
                entry.role = TranscriptRole::Error;
                entry.text = marked;
                return Some(index);
            }
        }
    }
    let index = entries.len();
    entries.push(TranscriptEntry::error(
        format!("history-partial-{}", partial.run_id),
        marked,
    ));
    Some(index)
}

fn contents_text(contents: &[Content]) -> String {
    let has_text = contents.iter().any(|content| {
        content.media_type == "text/plain"
            && matches!(
                &content.body,
                ContentBody::Inline(serde_json::Value::String(text)) if !text.is_empty()
            )
    });
    contents
        .iter()
        .enumerate()
        .filter_map(|(index, content)| {
            if content.media_type.starts_with("image/") {
                if has_text {
                    None
                } else {
                    Some(format!("[Image #{}]", index + 1))
                }
            } else {
                match &content.body {
                    ContentBody::Inline(serde_json::Value::String(text)) => Some(text.clone()),
                    body => serde_json::to_string(body).ok(),
                }
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn model_text(message: &ModelMessage) -> String {
    let has_text = message
        .content
        .iter()
        .any(|content| matches!(content, ModelContent::Text { text } if !text.is_empty()));
    message
        .content
        .iter()
        .enumerate()
        .filter_map(|(index, content)| match content {
            ModelContent::Text { text } => Some(text.clone()),
            ModelContent::Data { media_type, .. } if media_type.starts_with("image/") => {
                if has_text {
                    None
                } else {
                    Some(format!("[Image #{}]", index + 1))
                }
            }
            ModelContent::ToolCall {
                name, arguments, ..
            } => Some(format!("{name}: {arguments}")),
            ModelContent::ToolResult { result, .. } => Some(result.to_string()),
            ModelContent::Continuation { .. } => None,
            ModelContent::Json { value } | ModelContent::Data { value, .. } => {
                Some(value.to_string())
            }
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use orchestral_core::model_protocol::ModelRole;
    use serde_json::json;

    #[test]
    fn restored_answers_render_once_without_provider_continuation() {
        let message = ModelMessage {
            role: ModelRole::Assistant,
            content: vec![
                ModelContent::Text {
                    text: "The visible answer".into(),
                },
                ModelContent::Continuation {
                    namespace: "fixture/provider-state".into(),
                    value: json!([
                        {"type":"reasoning","encrypted_content":"PRIVATE_CIPHERTEXT"},
                        {"type":"message","content":[{"type":"output_text","text":"The visible answer"}]},
                    ]),
                },
            ],
        };
        assert_eq!(model_text(&message), "The visible answer");
        let private_only = ModelMessage {
            role: ModelRole::Assistant,
            content: message.content[1..].to_vec(),
        };
        assert!(model_text(&private_only).is_empty());
    }
}
