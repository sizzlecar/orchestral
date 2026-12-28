//! Historical process observations for summaries only. These model-visible
//! records have call IDs and names, not the Host's verified tool identities.
//! They must never authorize an action or satisfy delivery verification.

use super::{
    placement, AgentSessionEvent, AgentSessionRecord, ModelContent, ModelMessage, ModelRole,
    SessionCompactionGroup,
};
use crate::tool_runtime::ProcessObservation;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt::Write;

fn is_process(name: &str) -> bool {
    matches!(name, "exec_command" | "write_stdin")
}

enum Process {
    Exited(i64),
    Running(u64),
    Unknown,
}

impl std::fmt::Display for Process {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Exited(code) => write!(f, "process exit_code={code}"),
            Self::Running(id) => write!(f, "process running session_id={id}"),
            Self::Unknown => f.write_str("process=unknown"),
        }
    }
}

impl Process {
    fn nonzero_exit(&self) -> bool {
        matches!(self, Process::Exited(code) if *code != 0)
    }

    fn from_result(result: &Value) -> Self {
        // Never infer a status from stream contents, a preview or an artifact.
        if !result["stdout"].is_string() || !result["stderr"].is_string() {
            return Self::Unknown;
        }
        // The compact inline success view omits alive=false.
        if result.get("alive").is_none()
            && result.get("session_id").is_none()
            && result["exit_code"] == 0
        {
            return Self::Exited(0);
        }
        let Ok(observed) = ProcessObservation::deserialize(result) else {
            return Self::Unknown;
        };
        match (observed.alive, observed.exit_code, observed.session_id) {
            (false, Some(code), None) => Self::Exited(code),
            (true, None, Some(id)) if id != 0 && result.get("exit_code").is_none() => {
                Self::Running(id)
            }
            _ => Self::Unknown,
        }
    }
}

/// A bare status is useful only when there is exactly one process to
/// attribute it to. Require the complete previous turn to be in scope.
/// Compaction, uncertain effects and incomplete batches are barriers.
pub(super) fn deferred_exit(
    records: &[AgentSessionRecord],
    anchor: u64,
    history_limit: usize,
) -> Option<(u64, ModelMessage)> {
    let prior = &records[(anchor - 1) as usize].run_id;
    let mut exit = None;
    for record in &records[anchor as usize..] {
        if record.run_id != *prior
            && matches!(record.payload, AgentSessionEvent::RunInputCommitted { .. })
        {
            break;
        }
        if record.run_id != *prior || record.session_seq - anchor >= history_limit as u64 {
            return None;
        }
        let (assistant, tool) = match &record.payload {
            AgentSessionEvent::RunOutputCommitted { .. } => continue,
            AgentSessionEvent::ToolExchangeCommitted {
                assistant, tool, ..
            } => (assistant, tool),
            _ => return None,
        };
        for item in &assistant.content {
            let ModelContent::ToolCall { call_id, name, .. } = item else {
                continue;
            };
            if !is_process(name.as_str()) {
                continue;
            }
            // The journal validates the set of IDs. Duplicates still make
            // a single result ambiguous, even across different tool names.
            if assistant
                .content
                .iter()
                .filter(|c| matches!(c, ModelContent::ToolCall { .. }))
                .count()
                != 1
            {
                return None;
            }
            let [ModelContent::ToolResult {
                call_id: id,
                result,
                is_error: false,
            }] = tool.content.as_slice()
            else {
                return None;
            };
            if exit.is_some() || id != call_id {
                return None;
            }
            let Process::Exited(code) = Process::from_result(result) else {
                return None;
            };
            exit = Some((record.session_seq, code));
        }
    }
    let (seq, code) = exit?;
    let text = format!("[historical process observation]\nprocess exit_code={code} call=1 session_seq={seq}..{seq}");
    Some((
        seq,
        placement::project_summary(&ModelMessage::text(ModelRole::Assistant, text)),
    ))
}

pub(super) struct Processes<'a>(BTreeMap<&'a str, (usize, Process)>);

impl<'a> Processes<'a> {
    pub(super) fn collect(group: &'a SessionCompactionGroup) -> Self {
        let contents = group.messages.iter().flat_map(|message| &message.content);
        let mut calls = BTreeMap::new();
        let mut position = 0;
        for content in contents.clone() {
            if let ModelContent::ToolCall { call_id, name, .. } = content {
                position += 1;
                let command = is_process(name.as_str()).then_some(position);
                // An ambiguous call ID is not evidence of a process.
                calls
                    .entry(call_id.as_str())
                    .and_modify(|index| *index = None)
                    .or_insert(command);
            }
        }
        let mut processes = BTreeMap::new();
        for content in contents {
            if let ModelContent::ToolResult {
                call_id,
                result,
                is_error: false,
            } = content
            {
                if let Some(Some(index)) = calls.get(call_id.as_str()) {
                    processes.insert(call_id.as_str(), (*index, Process::from_result(result)));
                }
            }
        }
        Self(processes)
    }

    pub(super) fn failed(&self) -> bool {
        self.0.values().any(|(_, process)| process.nonzero_exit())
    }

    pub(super) fn status(&self, id: &str, is_error: bool) -> &'static str {
        if is_error {
            "failed"
        } else if self.0.contains_key(id) {
            "returned"
        } else {
            "succeeded"
        }
    }

    // Put typed facts before any long payload or call ID. A clipped argument
    // or stream must not conceal a nonzero exit elsewhere in the same batch.
    pub(super) fn append_to(&self, text: &mut String) {
        for prioritize_failure in [true, false] {
            for (position, process) in self.0.values() {
                if process.nonzero_exit() != prioritize_failure {
                    continue;
                }
                write!(text, "\n{process} call={position}").unwrap();
            }
        }
    }
}

/// Keep recent process facts independent of the generated narrative. Only
/// numeric fields enter this index. Use the source range and ordinal to look
/// up the original command, never a partial argument or model-supplied ID.
pub(super) fn recent_receipts(groups: &[SessionCompactionGroup], budget: usize) -> String {
    const HEADER: &str = "\n\n[recent historical process observations]";
    const OMITTED: &str = "\n[older observations omitted]";
    let mut remaining = budget.saturating_sub(HEADER.len());
    let mut lines = Vec::new();
    for group in groups.iter().rev() {
        let mut facts: Vec<_> = Processes::collect(group).0.into_values().collect();
        facts.sort_unstable_by_key(|(position, _)| *position);
        for (position, process) in facts.into_iter().rev() {
            let line = format!(
                "\n{process} call={position} session_seq={}..{}",
                group.source.first_session_seq, group.source.last_session_seq
            );
            if line.len() > remaining {
                // Drop whole lines until the omission marker fits.
                while remaining < OMITTED.len() {
                    let Some(oldest) = lines.pop() else {
                        return String::new();
                    };
                    remaining += String::len(&oldest);
                }
                lines.push(OMITTED.to_owned());
                lines.reverse();
                return format!("{HEADER}{}", lines.concat());
            }
            remaining -= line.len();
            lines.push(line);
        }
    }
    if lines.is_empty() {
        return String::new();
    }
    lines.reverse();
    format!("{HEADER}{}", lines.concat())
}

#[cfg(test)]
mod tests;
