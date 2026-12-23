//! A reminder about one unobserved exit, never a process verdict or a dispatch.

use super::*;
use crate::tool_runtime::ProcessObservation;

#[cfg(test)]
mod tests;

pub(super) fn reminder(records: &[AgentSessionRecord], run: &RunId) -> Option<String> {
    // A final-looking stdout chunk may lead straight to an answer. Retain
    // the later reminder if the next exchange moved on without a poll.
    let (latest, earlier) = records.split_last()?;
    if latest.run_id != *run {
        return None;
    }
    let AgentSessionEvent::ToolExchangeCommitted {
        assistant: following,
        ..
    } = &latest.payload
    else {
        return None;
    };
    let mut pending = launches(latest).chain(
        earlier
            .last()
            .filter(|r| r.run_id == *run)
            .into_iter()
            .flat_map(launches)
            .filter(|(id, _)| {
                !following.content.iter().any(|call| {
                    matches!(call,
                        ModelContent::ToolCall { name, arguments, .. }
                            if name == "write_stdin" && arguments["session_id"] == *id
                    )
                })
            })
            .map(|(id, _)| (id, true)),
    );
    let (id, true) = pending.next()? else {
        return None;
    };
    if pending.next().is_some() {
        return None;
    }
    Some(format!(
        r#"No exit observed for process session {id}. Output alone cannot establish success. If its result matters, call write_stdin({{"session_id":{id},"wait_mode":"completion","yield_time_ms":60000}}) or report it as unverified. Respect instructions to leave work running."#
    ))
}

// Return every non-interactive live launch for ambiguity checks, even
// when no early reminder is warranted for that launch.
fn launches(record: &AgentSessionRecord) -> impl Iterator<Item = (u64, bool)> + '_ {
    let pair = match &record.payload {
        AgentSessionEvent::ToolExchangeCommitted {
            assistant, tool, ..
        } => Some((assistant, tool)),
        _ => None,
    };
    pair.into_iter().flat_map(|(assistant, tool)| {
        tool.content.iter().filter_map(move |item| {
            let ModelContent::ToolResult {
                call_id,
                result,
                is_error: false,
            } = item
            else {
                return None;
            };
            // Only structured status on the paired builtin may supply the id.
            // Skip spills and errors. Never infer an id or status from stream text.
            if result.get("alive")?.as_bool() != Some(true) {
                return None;
            }
            let ProcessObservation {
                alive: true,
                session_id: Some(id),
                exit_code: None,
            } = ProcessObservation::deserialize(result).ok()?
            else {
                return None;
            };
            if id == 0 {
                return None;
            }
            let args = assistant.content.iter().find_map(|call| match call {
                ModelContent::ToolCall {
                    call_id: key,
                    name,
                    arguments,
                    ..
                } if key == call_id
                    && name == "exec_command"
                    && arguments.get("tty").is_none_or(|v| v == false)
                    && arguments.get("stdin_open").is_none_or(|v| v == false) =>
                {
                    Some(arguments)
                }
                _ => None,
            })?;
            let immediate = args
                .get("wait_mode")
                .is_none_or(|mode| mode == "completion")
                && result["stdout"]
                    .as_str()
                    .is_some_and(|s| !s.trim().is_empty());
            Some((id, immediate))
        })
    })
}
