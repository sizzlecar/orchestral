//! Search original observations in a batch that also contains session reads.

use orchestral_core::agent_session::AgentSessionRecord;
use orchestral_core::model_protocol::ModelContent;
use serde::Deserialize;
use serde_json::value::RawValue;

use super::{
    preview::{match_start, Preview},
    AgentSessionEvent, BTreeSet, ReadableRecord, SESSION_READ,
};

/// Borrow from the exact readable bytes so a copied value earlier in the
/// same exchange cannot steal the offset of an independent observation.
#[derive(Deserialize)]
struct Record<'a> {
    #[serde(borrow)]
    payload: Exchange<'a>,
}

#[derive(Deserialize)]
struct Exchange<'a> {
    #[serde(borrow)]
    assistant: Parts<'a>,
    #[serde(borrow)]
    tool: Parts<'a>,
}

#[derive(Deserialize)]
struct Parts<'a> {
    #[serde(borrow)]
    content: Vec<&'a RawValue>,
}

pub(super) fn search(record: &AgentSessionRecord, query: &str) -> Result<Option<Preview>, String> {
    let ordinary = || Preview::search(&ReadableRecord::new(record)?, query);
    if query.is_empty() {
        return ordinary();
    }
    let AgentSessionEvent::ToolExchangeCommitted {
        assistant, tool, ..
    } = &record.payload
    else {
        return ordinary();
    };
    let reads = assistant
        .content
        .iter()
        .filter_map(|part| match part {
            ModelContent::ToolCall { name, call_id, .. } if name == SESSION_READ => Some(call_id),
            _ => None,
        })
        .collect::<BTreeSet<_>>();
    if reads.is_empty() {
        return ordinary();
    }
    let original = |part: &ModelContent| match part {
        ModelContent::ToolCall { call_id, .. } | ModelContent::ToolResult { call_id, .. } => {
            !reads.contains(call_id)
        }
        ModelContent::Continuation { .. } => false,
        _ => true,
    };
    if !assistant.content.iter().any(original) {
        // The journal validates that the tool message contains exactly
        // the results of the assistant's calls.
        return Ok(None);
    }
    let readable = ReadableRecord::new(record)?;
    let text = serde_jcs::to_string(&readable.value).map_err(|e| e.to_string())?;
    let Record { payload } = serde_json::from_str(&text).map_err(|e| e.to_string())?;
    for (message, parts) in [(assistant, payload.assistant), (tool, payload.tool)] {
        for (part, raw) in message.content.iter().zip(parts.content) {
            if !original(part) || raw.get() == "null" {
                continue;
            }
            let slot = raw.get();
            if let Some(start) = match_start(slot, query) {
                // RawValue is a slice of text, including the original JSON escaping.
                let base = slot.as_ptr() as usize - text.as_ptr() as usize;
                return Ok(Some(Preview::from_part(slot, start, base, query)));
            }
        }
    }
    Ok(None)
}
