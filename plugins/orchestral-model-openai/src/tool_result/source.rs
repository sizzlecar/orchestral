//! Line coordinates belong to the transient model view. Keep the canonical
//! tool result byte-for-byte usable for edits, replay and other encodings.

use crate::{ModelContent, ModelMessage, ModelRole};
use serde_json::Value;
use std::collections::BTreeMap;

/// Results can arrive out of order, across multiple Tool messages. Only
/// associate them with unambiguous calls in the current Assistant batch.
/// Native call IDs may be reused across batches and are only for the wire.
#[derive(Default)]
pub(crate) struct PendingReads<'a>(BTreeMap<&'a str, bool>);

impl<'a> PendingReads<'a> {
    pub(crate) fn observe(&mut self, message: &'a ModelMessage) {
        if message.role == ModelRole::Tool {
            return;
        }
        self.0.clear();
        if message.role == ModelRole::Assistant {
            for part in &message.content {
                if let ModelContent::ToolCall { call_id, name, .. } = part {
                    self.0
                        .entry(call_id.as_str())
                        .and_modify(|eligible| *eligible = false)
                        .or_insert(name == "file_read");
                }
            }
        }
    }

    pub(crate) fn take(&mut self, id: &str) -> bool {
        self.0.remove(id) == Some(true)
    }
}

/// Return absolute coordinates only for complete lines. An overlapping
/// reread can retain just a suffix with a pointer to the earlier page.
pub(super) fn first_line(result: &Value, field: &str, text: &str) -> Option<u64> {
    for key in ["workspace", "path", "revision"] {
        if result[key].as_str()?.is_empty() {
            return None;
        }
    }
    let start = result["start_line"].as_u64()?;
    let first = match field {
        "content" if result.get("remaining_content").is_none() => start,
        "remaining_content" if result.get("content").is_none() => {
            let first = result["remaining_from_line"].as_u64()?;
            let prefix = &result["prefix_in_prior_read"];
            if first <= start || prefix["start_line"] != start || prefix["end_line"] != first - 1 {
                return None;
            }
            first
        }
        _ => return None,
    };
    let last = result["end_line"].as_u64()?;
    let eof = result["eof"].as_bool()?;
    let reasons = result["truncation_reasons"].as_array()?;
    if start == 0
        || result["next_offset"] != last.checked_add(1)?
        || result["truncated"].as_bool()? == eof
        || !result["truncated_line_numbers"].as_array()?.is_empty()
        || reasons.is_empty() != eof
        || reasons
            .iter()
            .any(|r| r != "line_limit" && r != "byte_limit")
        || (!eof && !text.ends_with('\n'))
    {
        return None;
    }
    let count = last.checked_sub(first)? + 1;
    // Avoid expanding unusually dense pages (e.g. thousands of empty lines).
    let overhead = count.saturating_mul(u64::from(last.ilog10()) + 2);
    (overhead <= 128 + text.len() as u64 / 4 && text.split_inclusive('\n').count() as u64 == count)
        .then_some(first)
}

#[cfg(test)]
mod tests;
