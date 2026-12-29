//! Match metadata on a single original call/result pair, never by searching
//! for IDs in arbitrary output. Search receipts can contain copies of matches.
use super::{preview::Preview, ReadableRecord, SessionReadQuery};
use orchestral_core::{
    agent_protocol::wire::RunId,
    agent_session::{AgentSessionEvent, AgentSessionRecord},
    model_protocol::ModelContent,
};
use std::collections::BTreeMap;

pub(super) const KINDS: &[&str] = &[
    "run_input_committed",
    "run_output_committed",
    "run_output_unverified",
    "tool_exchange_committed",
    "skill_loaded",
    "effect_uncertainty_committed",
];

pub(super) fn validate(args: &SessionReadQuery) -> Result<(), String> {
    let fields = [
        args.tool.as_deref(),
        args.check_id.as_deref(),
        args.run_id.as_ref().map(|run| run.as_str()),
    ];
    if args.process_id == Some(0)
        || args
            .kind
            .as_ref()
            .is_some_and(|kind| !KINDS.contains(&kind.as_str()))
        || fields
            .iter()
            .flatten()
            .any(|field| field.is_empty() || field.len() > 1024)
    {
        return Err("invalid Session search filter".into());
    }
    if args.request.session_seq.is_some()
        && (args.kind.is_some() || args.process_id.is_some() || fields.iter().any(Option::is_some))
    {
        return Err("search filters cannot be combined with a session_seq read".into());
    }
    Ok(())
}

pub(super) struct Search<'a> {
    args: &'a SessionReadQuery,
    // A cursor can start after launch. Reconstruct the association from the
    // entire immutable prefix, keeping IDs from different Runs separate.
    launches: BTreeMap<&'a RunId, (u64, u64)>,
}

impl<'a> Search<'a> {
    pub(super) fn new(args: &'a SessionReadQuery, records: &'a [AgentSessionRecord]) -> Self {
        let mut launches = BTreeMap::new();
        if let Some(check) = args.check_id.as_deref() {
            for record in records {
                let AgentSessionEvent::ToolExchangeCommitted {
                    assistant, tool, ..
                } = &record.payload
                else {
                    continue;
                };
                if !assistant.content.iter().any(|part| matches!(part, ModelContent::ToolCall {name,call_id,..} if name == "exec_command" && call_id.as_str() == check)) {
                    continue;
                }
                for part in &tool.content {
                    if let ModelContent::ToolResult {
                        call_id,
                        result,
                        is_error: false,
                    } = part
                    {
                        if let Some(id) = result["session_id"]
                            .as_u64()
                            .or_else(|| result["test_summary"]["process_id"].as_u64())
                            .filter(|_| call_id.as_str() == check)
                        {
                            launches.insert(&record.run_id, (record.session_seq, id));
                        }
                    }
                }
            }
        }
        Self { args, launches }
    }

    pub(super) fn find(
        &self,
        record: &AgentSessionRecord,
        readable: &ReadableRecord,
        query: &str,
    ) -> Result<Option<Preview>, String> {
        let args = self.args;
        if args
            .kind
            .as_ref()
            .is_some_and(|kind| readable.value["payload"]["type"] != *kind)
        {
            return Ok(None);
        }
        let typed = args.tool.is_some() || args.check_id.is_some() || args.process_id.is_some();
        let AgentSessionEvent::ToolExchangeCommitted {
            assistant, tool, ..
        } = &record.payload
        else {
            return if typed {
                Ok(None)
            } else {
                Preview::search(readable, query)
            };
        };
        let recall = |name: &str| matches!(name, "session_read" | "artifact_read");
        if !typed
            && (query.is_empty()
                || !assistant
                    .content
                    .iter()
                    .any(|part| matches!(part, ModelContent::ToolCall{name,..} if recall(name))))
        {
            return Preview::search(readable, query);
        }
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
            if args
                .tool
                .as_ref()
                .map_or_else(|| recall(name), |tool| name != tool)
            {
                continue;
            }
            let Some((slot, result)) =
                tool.content
                    .iter()
                    .enumerate()
                    .find_map(|(i, item)| match item {
                        ModelContent::ToolResult {
                            call_id: id,
                            result,
                            ..
                        } if id == call_id => Some((i, result)),
                        _ => None,
                    })
            else {
                continue;
            };
            let mut target = args.process_id;
            if let Some(check) = args.check_id.as_deref() {
                match name.as_str() {
                    "exec_command" if call_id.as_str() == check => {}
                    "write_stdin" => {
                        let Some(&(seq, id)) = self.launches.get(&record.run_id) else {
                            continue;
                        };
                        if seq >= record.session_seq || target.is_some_and(|wanted| wanted != id) {
                            continue;
                        }
                        target = Some(id);
                    }
                    _ => continue,
                }
            }
            if let Some(id) = target {
                match name.as_str() {
                    "exec_command"
                        if result["session_id"] == id
                            || result["test_summary"]["process_id"] == id => {}
                    "write_stdin" if result["processes"].is_array() => {
                        // With a multi-process receipt a sibling may contain
                        // the query. Keep the process and text predicates joined.
                        if let Some(entry) = result["processes"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .find(|entry| entry["session_id"] == id)
                        {
                            if let Some(hit) = Preview::member(readable, entry, query)? {
                                return Ok(Some(hit));
                            }
                        }
                        continue;
                    }
                    "write_stdin" if arguments["session_id"] == id => {}
                    _ => continue,
                }
            }
            let payload = &readable.value["payload"];
            for content in [
                &payload["tool"]["content"][slot],
                &payload["assistant"]["content"][index],
            ] {
                if let Some(hit) = Preview::member(readable, content, query)? {
                    return Ok(Some(hit));
                }
            }
        }
        Ok(None)
    }
}
