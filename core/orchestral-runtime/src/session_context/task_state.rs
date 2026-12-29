//! A bounded index into the original journal. Rebuild from the selected
//! prefix on every projection, never by interpreting a generated summary.
//! Only typed numbers and validated object IDs can enter Host guidance.
//! Keep user text and assistant claims in their original roles, by reference.

use super::{AgentSessionEvent, AgentSessionRecord, ModelContent, RunId};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};

#[derive(Default, Serialize)]
struct TaskIndex {
    initial_user_seq: Option<u64>,
    run_objective_seq: Option<u64>,
    latest_user_seq: Option<u64>,
    recent_user_seqs: VecDeque<u64>,
    assistant_claim_seqs: VecDeque<u64>,
    checkout_observations: VecDeque<Revision>,
    recent_command_seqs: VecDeque<u64>,
    recent_tests: VecDeque<TestEvidence>,
    // Process IDs are scoped to the Run. Never tell a new Run it can control
    // an older process even if the numeric ID happens to be reused.
    running_at_last_observation: BTreeMap<u64, u64>,
    omitted: bool,
}

#[derive(Serialize)]
struct Revision {
    seq: u64,
    call: usize,
    head: String,
}

#[derive(Serialize)]
struct TestEvidence {
    #[serde(skip)]
    run_id: RunId,
    seq: u64,
    call: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    process_id: Option<u64>,
    #[serde(flatten)]
    summary: TestSummary,
}

// No arbitrary text from a command, label or test name is trusted here.
#[derive(Deserialize, Serialize)]
struct TestSummary {
    passed: u64,
    failed: u64,
    ignored: u64,
    filtered_out: u64,
    complete: bool,
    exit_code: Option<i64>,
}

fn push<T>(entries: &mut VecDeque<T>, value: T, cap: usize, omitted: &mut bool) {
    if entries.len() == cap {
        entries.pop_front();
        *omitted = true;
    }
    entries.push_back(value);
}

impl TaskIndex {
    fn observe_process(
        &mut self,
        record: &AgentSessionRecord,
        call: usize,
        id: Option<u64>,
        result: &Value,
        current: bool,
    ) {
        let seq = record.session_seq;
        if let Some(id) = id.filter(|_| current) {
            if result["exit_code"].is_i64()
                || matches!(
                    result["status"].as_str(),
                    Some("succeeded" | "failed" | "cancelled")
                )
            {
                self.running_at_last_observation.remove(&id);
            } else if result["alive"] == true || result["status"] == "running" {
                self.running_at_last_observation.insert(id, seq);
            }
        }
        let Some(value) = result.get("test_summary") else {
            return;
        };
        let Ok(summary) = TestSummary::deserialize(value) else {
            return;
        };
        // A retained result can be read multiple times; keep one observation
        // per process in this Run. Never add counts from incremental reads.
        if let Some(id) = id {
            self.recent_tests
                .retain(|test| test.process_id != Some(id) || test.run_id != record.run_id);
        }
        let receipt = TestEvidence {
            run_id: record.run_id.clone(),
            seq,
            call,
            process_id: id,
            summary,
        };
        push(&mut self.recent_tests, receipt, 4, &mut self.omitted);
    }

    fn observe(&mut self, record: &AgentSessionRecord, current: bool) {
        let seq = record.session_seq;
        let (assistant, tool) = match &record.payload {
            AgentSessionEvent::RunInputCommitted { .. } => {
                self.initial_user_seq.get_or_insert(seq);
                self.latest_user_seq = Some(seq);
                if current {
                    self.run_objective_seq.get_or_insert(seq);
                }
                push(&mut self.recent_user_seqs, seq, 8, &mut self.omitted);
                return;
            }
            AgentSessionEvent::RunOutputCommitted { .. } => {
                push(&mut self.assistant_claim_seqs, seq, 4, &mut self.omitted);
                return;
            }
            AgentSessionEvent::ToolExchangeCommitted {
                assistant, tool, ..
            } => (assistant, tool),
            _ => return,
        };
        if assistant
            .content
            .iter()
            .any(|part| matches!(part, ModelContent::Text{text} if !text.trim().is_empty()))
        {
            push(&mut self.assistant_claim_seqs, seq, 4, &mut self.omitted);
        }
        let mut command = false;
        for (index, part) in assistant.content.iter().enumerate() {
            let ModelContent::ToolCall {
                name,
                call_id,
                arguments,
                ..
            } = part
            else {
                continue;
            };
            if !matches!(name.as_str(), "exec_command" | "write_stdin") {
                continue;
            }
            let Some(result) = tool.content.iter().find_map(|part| match part {
                ModelContent::ToolResult {
                    call_id: id,
                    is_error: false,
                    result,
                } if id == call_id => Some(result),
                _ => None,
            }) else {
                continue;
            };
            command = true;
            if name == "exec_command" {
                if let Some(head) = observed_head(arguments, result) {
                    push(
                        &mut self.checkout_observations,
                        Revision {
                            seq,
                            call: index,
                            head: head.to_owned(),
                        },
                        4,
                        &mut self.omitted,
                    );
                }
                self.observe_process(
                    record,
                    index,
                    result["session_id"]
                        .as_u64()
                        .or_else(|| result["test_summary"]["process_id"].as_u64()),
                    result,
                    current,
                );
            } else if let Some(entries) = result["processes"].as_array() {
                for entry in entries {
                    self.observe_process(
                        record,
                        index,
                        entry["session_id"].as_u64(),
                        entry,
                        current,
                    );
                }
            } else {
                self.observe_process(
                    record,
                    index,
                    arguments["session_id"].as_u64(),
                    result,
                    current,
                );
            }
        }
        if command {
            push(&mut self.recent_command_seqs, seq, 6, &mut self.omitted)
        }
    }
}

// Only an explicit, successful checkout query is a revision observation.
// In particular, never lift a hash from a patch, a search hit or a log.
fn observed_head<'a>(args: &Value, result: &'a Value) -> Option<&'a str> {
    if result["exit_code"] != 0 || result["truncated"] == true || result["stdout_continued"] == true
    {
        return None;
    }
    let command = args["cmd"].as_str()?.trim();
    if !matches!(
        command,
        "git rev-parse HEAD" | "git rev-parse --verify HEAD"
    ) {
        return None;
    }
    let head = result["stdout"].as_str()?.trim();
    (matches!(head.len(), 40 | 64) && head.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then_some(head)
}

pub(super) fn notice(
    records: &[AgentSessionRecord],
    run: &RunId,
    history_limit: usize,
    deferred: bool,
) -> Option<String> {
    if !deferred
        && !records.iter().any(|record| {
            super::is_compaction_summary_record(record)
                && (history_limit > 0 || record.run_id == *run)
        })
    {
        return None;
    }
    let mut index = TaskIndex::default();
    for record in records {
        let current = record.run_id == *run;
        if current || history_limit > 0 {
            index.observe(record, current);
        }
    }
    if index.running_at_last_observation.len() > 16 {
        let mut running = std::mem::take(&mut index.running_at_last_observation)
            .into_iter()
            .collect::<Vec<_>>();
        running.sort_unstable_by_key(|&(_, seq)| std::cmp::Reverse(seq));
        index
            .running_at_last_observation
            .extend(running.into_iter().take(16));
        index.omitted = true;
    }
    let state = serde_json::to_string(&index).ok()?;
    Some(format!("Task index (session_read session_seq, call = zero-based assistant content index). Later user corrections override conflicting earlier instructions. Assistant claims are unverified. Process and checkout observations are historical, not proof of current state.\n{state}"))
}

#[cfg(test)]
mod tests;
