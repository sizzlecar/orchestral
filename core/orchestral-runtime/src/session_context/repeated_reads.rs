//! Shrink a repeated full read only while its original body is still present
//! in this request. Rebuild the references from scratch after compaction.
use super::*;
use serde_json::Value;

#[derive(Default)]
struct VisibleReads {
    // (workspace, path) -> (revision, content)
    files: BTreeMap<(String, String), (String, String)>,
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
            let (Some(workspace), Some(path), Some(revision), Some(content)) = (
                result["workspace"].as_str(),
                result["path"].as_str(),
                result["revision"].as_str(),
                result["content"].as_str(),
            ) else {
                continue;
            };
            let key = (workspace.to_owned(), path.to_owned());
            if result["start_line"] != 1
                || result["eof"] != true
                || result["truncated"] != false
                || content.len() < 256
            {
                self.files.remove(&key);
                continue;
            }
            if let Some((prior_revision, body)) = self.files.get(&key) {
                if prior_revision == revision && body == content {
                    if let Value::Object(fields) = result {
                        fields.remove("content");
                        fields.insert(
                            "content_unchanged_since_full_read".into(),
                            Value::Bool(true),
                        );
                    }
                    continue;
                }
            }
            self.files
                .insert(key, (revision.to_owned(), content.to_owned()));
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
