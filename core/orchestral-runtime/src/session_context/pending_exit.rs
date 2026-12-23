//! A reminder about one unobserved exit, never a process verdict or a dispatch.

use super::*;
use crate::tool_runtime::ProcessObservation;

#[cfg(test)]
mod tests;

pub(super) fn reminder(records: &[AgentSessionRecord], run: &RunId) -> Option<String> {
    // The launch already includes polling instructions. Remind once if the
    // next exchange moved on. Do not carry the cue across user input, a
    // summary, or a Run boundary, even if session numbers happen to match.
    let [.., launch, next] = records else {
        return None;
    };
    if launch.run_id != *run || next.run_id != *run {
        return None;
    }
    let AgentSessionEvent::ToolExchangeCommitted {
        assistant, tool, ..
    } = &launch.payload
    else {
        return None;
    };
    let AgentSessionEvent::ToolExchangeCommitted {
        assistant: following,
        ..
    } = &next.payload
    else {
        return None;
    };
    let mut pending = tool.content.iter().filter_map(|item| {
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
        if id == 0
            || !assistant.content.iter().any(|call| {
                matches!(call,
                    ModelContent::ToolCall { call_id: key, name, arguments, .. }
                        if key == call_id && name == "exec_command"
                            && arguments.get("tty").is_none_or(|v| v == false)
                            && arguments.get("stdin_open").is_none_or(|v| v == false)
                )
            })
        {
            return None;
        }
        let polled = following.content.iter().any(|call| {
            matches!(call,
                ModelContent::ToolCall { name, arguments, .. }
                    if name == "write_stdin" && arguments["session_id"] == id
            )
        });
        (!polled).then_some(id)
    });
    let id = pending.next()?;
    if pending.next().is_some() {
        return None;
    }
    Some(format!(
        r#"No exit observed for process session {id}. Output alone cannot establish success. If its result matters, call write_stdin({{"session_id":{id},"wait_mode":"completion","yield_time_ms":60000}}) or report it as unverified. Respect instructions to leave work running."#
    ))
}
