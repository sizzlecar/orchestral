//! Shrink a repeated read only while its original body is still present
//! in this request. Rebuild the references from scratch after compaction.
use super::*;
use serde_json::Value;

struct Page {
    first: usize,
    last: usize,
    eof: bool,
    content: String,
}

impl Page {
    fn complete_lines(result: &Value) -> Option<Self> {
        let content = result["content"].as_str()?;
        let first = usize::try_from(result["start_line"].as_u64()?).ok()?;
        let last = usize::try_from(result["end_line"].as_u64()?).ok()?;
        let eof = result["eof"].as_bool()?;
        let reasons = result["truncation_reasons"].as_array()?;
        if content.len() < 256
            || first == 0
            || last < first
            || result["next_offset"].as_u64()? != last.checked_add(1)? as u64
            || result["truncated"].as_bool()? == eof
            || !result["truncated_line_numbers"].as_array()?.is_empty()
            || reasons.is_empty() != eof
            || reasons.iter().any(|r| r != "line_limit" && r != "byte_limit")
            // A byte cap can clip the first line without listing its number.
            || (!eof && !content.ends_with('\n'))
            || content.split_inclusive('\n').count() != last - first + 1
        {
            return None;
        }
        Some(Self {
            first,
            last,
            eof,
            content: content.to_owned(),
        })
    }

    fn covers(&self, other: &Self) -> bool {
        self.first <= other.first
            && self.last >= other.last
            && other.eof == (self.eof && other.last == self.last)
            && self
                .content
                .split_inclusive('\n')
                .skip(other.first - self.first)
                .take(other.last - other.first + 1)
                .eq(other.content.split_inclusive('\n'))
    }
}

#[derive(Default)]
struct VisibleReads {
    // Only pages whose bodies remain in this model request may be referenced.
    files: BTreeMap<(String, String), (String, Vec<Page>)>,
}

impl VisibleReads {
    fn observe(&mut self, assistant: &ModelMessage, tool: &mut ModelMessage) {
        for item in &mut tool.content {
            let ModelContent::ToolResult {
                call_id,
                result,
                is_error: false,
            } = item
            else {
                continue;
            };
            if !assistant.content.iter().any(|call| matches!(call,
                ModelContent::ToolCall {call_id:id, name, ..} if id == call_id && name == "file_read")) {
                continue;
            }
            let (Some(workspace), Some(path), Some(revision)) = (
                result["workspace"].as_str(),
                result["path"].as_str(),
                result["revision"].as_str(),
            ) else {
                continue;
            };
            if workspace.is_empty() || path.is_empty() || revision.is_empty() {
                continue;
            }
            let key = (workspace.to_owned(), path.to_owned());
            let (version, pages) = self.files.entry(key).or_default();
            if version != revision {
                revision.clone_into(version);
                pages.clear();
            }
            let Some(page) = Page::complete_lines(result) else {
                continue;
            };
            let Some(prior) = pages.iter().rev().find(|prior| prior.covers(&page)) else {
                pages.push(page);
                continue;
            };
            if let Value::Object(fields) = result {
                fields.remove("content");
                if page.first == 1 && page.eof {
                    fields.insert(
                        "content_unchanged_since_full_read".into(),
                        Value::Bool(true),
                    );
                } else {
                    fields.insert(
                        "content_in_prior_read".into(),
                        serde_json::json!({
                            "start_line": prior.first, "end_line": prior.last
                        }),
                    );
                }
            }
        }
    }
}

pub(super) fn compact(groups: &mut BTreeMap<u64, MessageGroup>) {
    let mut visible = VisibleReads::default();
    for group in groups
        .values_mut()
        .filter(|group| group.pinned && group.active_compactable)
    {
        if let [assistant, tool] = group.messages.as_mut_slice() {
            visible.observe(assistant, tool);
        }
    }
}

/// Recovery still checks the full durable exchange against the effect journal.
/// Only the final model view may contain a reference to an earlier body.
pub(crate) fn ends_with_exchange(
    messages: &[ModelMessage],
    assistant: &ModelMessage,
    tool: &ModelMessage,
) -> bool {
    let [prefix @ .., actual_assistant, actual_tool] = messages else {
        return false;
    };
    if actual_assistant != assistant {
        return false;
    }
    if actual_tool == tool {
        return true;
    }
    let mut visible = VisibleReads::default();
    for pair in prefix.windows(2) {
        if pair[1].role == ModelRole::Tool {
            visible.observe(&pair[0], &mut pair[1].clone());
        }
    }
    let mut projected = tool.clone();
    visible.observe(assistant, &mut projected);
    actual_tool == &projected
}

#[cfg(test)]
mod tests;
