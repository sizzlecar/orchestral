//! Compact, atomic receipts for the Artifact page output contract.

use super::*;
use std::ops::RangeInclusive;

// Separate the range of journal records from the byte cursor. A lookup,
// an empty page or a different tool must never extend a sequential read.
struct Page {
    tool: String,
    reference: String,
    digest: Option<String>,
    size: u64,
    offset: u64,
    next: u64,
}

impl Page {
    fn follows(&self, prior: &Self) -> bool {
        self.tool == prior.tool
            && self.reference == prior.reference
            && self.digest == prior.digest
            && self.size == prior.size
            && self.offset == prior.next
    }
}

pub(super) struct Observation {
    source: SessionSourceRange,
    receipts: Vec<String>,
    standalone: bool,
    page: Option<Page>,
}

impl Observation {
    pub(super) fn render(&self) -> String {
        self.render_from(self.source.first_session_seq)
    }

    fn render_from(&self, first: u64) -> String {
        self.receipts
            .iter()
            .map(|receipt| {
                format!(
                    "session_seq={first}..{} {receipt}",
                    self.source.last_session_seq
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn follows(&self, prior: &Self) -> bool {
        self.source.first_session_seq.checked_sub(1) == Some(prior.source.last_session_seq)
            && self
                .page
                .as_ref()
                .zip(prior.page.as_ref())
                .is_some_and(|(next, prev)| next.follows(prev))
    }
}

/// Reserve the latest cursor once, with the full source range for recall.
/// Skip mixed exchanges, which must stay together in the inspection index.
pub(super) fn reservations(
    candidates: &[ExtractiveCandidate],
) -> Vec<(RangeInclusive<usize>, String)> {
    let mut runs = Vec::new();
    let mut pages = candidates.iter().enumerate().rev().peekable();
    while let Some((end, candidate)) = pages.next() {
        let Some(latest) = candidate
            .continuation_observation
            .as_ref()
            .filter(|p| p.standalone)
        else {
            continue;
        };
        let mut first = latest;
        let mut start = end;
        while let Some((index, earlier)) = pages.peek() {
            let Some(prior) = earlier
                .continuation_observation
                .as_ref()
                .filter(|p| p.standalone && first.follows(p))
            else {
                break;
            };
            first = prior;
            start = *index;
            pages.next();
        }
        runs.push((
            start..=end,
            latest.render_from(first.source.first_session_seq),
        ));
    }
    runs
}

pub(super) fn artifact_page_observation(group: &SessionCompactionGroup) -> Option<Observation> {
    let standalone = group
        .messages
        .iter()
        .flat_map(|m| &m.content)
        .filter(|item| matches!(item, ModelContent::ToolCall { .. }))
        .count()
        == 1;
    let mut page = None;
    // A receipt for a successful page must not displace an error from the
    // same atomic exchange. Keep the general outcome renderer in that case.
    if group
        .messages
        .iter()
        .flat_map(|message| &message.content)
        .any(|content| matches!(content, ModelContent::ToolResult { is_error: true, .. }))
    {
        return None;
    }
    let mut receipts = Vec::new();
    for message in &group.messages {
        for content in &message.content {
            let ModelContent::ToolResult {
                call_id,
                result,
                is_error: false,
            } = content
            else {
                continue;
            };
            let artifact_ref = result.get("artifact_ref")?.as_str()?;
            let offset = result.get("offset")?.as_u64()?;
            let next = result.get("next_offset")?.as_u64()?;
            let size = result.get("total_bytes")?.as_u64()?;
            let complete = result.get("complete")?.as_bool()?;
            let bytes = result.get("bytes_read")?.as_u64()?;
            let text = result.get("content")?.as_str()?;
            if artifact_ref.is_empty()
                || next > size
                || next.checked_sub(offset) != Some(bytes)
                || bytes != text.len() as u64
                || complete != (next == size)
                || (!complete && bytes == 0)
            {
                return None;
            }
            let (name, arguments) = group
                .messages
                .iter()
                .flat_map(|message| &message.content)
                .find_map(|content| match content {
                    ModelContent::ToolCall {
                        call_id: candidate,
                        name,
                        arguments,
                        ..
                    } if candidate == call_id => Some((name, arguments)),
                    _ => None,
                })?;
            let mut continuation = serde_json::json!({"artifact_ref":artifact_ref,"next_offset":next,"complete":complete});
            if let Some(matched) = result.get("match_found") {
                if matched.as_bool()? != (bytes > 0) {
                    return None;
                }
                continuation["match_found"] = matched.clone();
                continuation["offset"] = offset.into();
            } else if standalone && bytes > 0 && arguments.get("find").is_none() {
                let digest = result.get("digest").or_else(|| arguments.get("digest"));
                if digest.is_none_or(|value| value.is_string()) {
                    page = Some(Page {
                        tool: name.clone(),
                        reference: artifact_ref.to_owned(),
                        digest: digest.and_then(|v| v.as_str()).map(str::to_owned),
                        size,
                        offset,
                        next,
                    });
                }
            }
            receipts.push(format!(
                "{name} status=succeeded {}",
                canonical_summary_json(&continuation).ok()?,
            ));
        }
    }
    (!receipts.is_empty()).then(|| Observation {
        source: group.source.clone(),
        standalone: standalone && receipts.len() == 1,
        receipts,
        page,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use orchestral_core::model_protocol::ModelToolCallId;

    fn page_group() -> SessionCompactionGroup {
        let call_id = ModelToolCallId::new("page");
        SessionCompactionGroup {
            source: single_range(3),
            messages: vec![
                ModelMessage {
                    role: ModelRole::Assistant,
                    content: vec![ModelContent::ToolCall {
                        call_id: call_id.clone(),
                        name: "custom_page_tool".to_owned(),
                        arguments: serde_json::json!({}),
                        extensions: Default::default(),
                    }],
                },
                ModelMessage {
                    role: ModelRole::Tool,
                    content: vec![ModelContent::ToolResult {
                        call_id,
                        result: serde_json::json!({
                            "artifact_ref":"opaque-reference", "offset":0,
                            "next_offset":6,"total_bytes":64,"complete":false,
                            "bytes_read":6,"content":"你好",
                        }),
                        is_error: false,
                    }],
                },
            ],
        }
    }

    #[test]
    fn continuation_requires_a_matching_successful_call_and_consistent_utf8_page() {
        assert!(artifact_page_observation(&page_group()).is_some());
        for corruption in [
            "offset",
            "next_offset",
            "complete",
            "bytes_read",
            "call",
            "error",
        ] {
            let mut group = page_group();
            let ModelContent::ToolResult {
                call_id,
                result,
                is_error,
            } = &mut group.messages[1].content[0]
            else {
                unreachable!();
            };
            match corruption {
                "offset" => result["offset"] = serde_json::json!(7),
                "next_offset" => result["next_offset"] = serde_json::json!(65),
                "complete" => result["complete"] = serde_json::json!(true),
                "bytes_read" => result["bytes_read"] = serde_json::json!(2),
                "call" => *call_id = ModelToolCallId::new("unrelated"),
                _ => *is_error = true,
            }
            assert!(artifact_page_observation(&group).is_none(), "{corruption}");
        }
        let mut mixed = page_group();
        mixed.messages[1].content.push(ModelContent::ToolResult {
            call_id: ModelToolCallId::new("failed-check"),
            result: serde_json::json!({"reason":"check failed"}),
            is_error: true,
        });
        assert!(artifact_page_observation(&mixed).is_none());
    }
}
