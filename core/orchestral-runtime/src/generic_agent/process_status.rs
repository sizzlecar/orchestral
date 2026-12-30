//! Share process status checks between command tracking and crash recovery.
//! Model-visible previews and stdout are never evidence of process state.
use super::*;
use crate::tool_runtime::{ProcessObservation, VerificationCapture};

// Closing a pipe can cause the child to act even when no bytes are sent.
// A malformed historical argument cannot establish a passive observation.
pub(super) fn is_stdin_poll(args: &serde_json::Value) -> bool {
    matches!(crate::tools::session_input(args), Ok(None))
}

// The executor defaults to output mode on a terminal. A short requested
// wait only limits observation time and does not change the mode.
pub(super) fn completion_poll(args: &serde_json::Value, output_wait: bool) -> bool {
    match args.get("wait_mode") {
        Some(mode) => mode == "completion",
        None => !output_wait,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ProcessStatus {
    Running { id: u64, output_wait: bool },
    Exited(i64),
}

impl ProcessStatus {
    pub(super) async fn inspect(
        runtime: &dyn AgentToolRuntime,
        output: &ToolOutput,
    ) -> Option<Self> {
        Self::observe(runtime, output, None).await
    }

    pub(super) async fn observe(
        runtime: &dyn AgentToolRuntime,
        output: &ToolOutput,
        capture: Option<&mut VerificationCapture>,
    ) -> Option<Self> {
        let result = match output {
            ToolOutput::Inline(value) => {
                if let Some(capture) = capture {
                    capture.observe(value);
                }
                ProcessObservation::deserialize(value).ok()?
            }
            ToolOutput::Artifact(artifact) => match capture {
                Some(capture) => {
                    runtime
                        .inspect_verification_artifact(artifact, capture)
                        .await?
                }
                None => runtime.inspect_process_artifact(artifact).await?,
            },
            _ => return None,
        };
        match (result.alive, result.exit_code, result.session_id) {
            (true, None, Some(id)) if id != 0 => Some(Self::Running {
                id,
                output_wait: result.output_wait_ms.is_some(),
            }),
            (false, Some(code), None) => Some(Self::Exited(code)),
            _ => None,
        }
    }
}

/// A retained result is a full snapshot. Never append it to incremental
/// output, or treat a list of statuses as a verified test transcript.
pub(super) struct ProcessBatch {
    pub(super) finished: BTreeMap<u64, serde_json::Value>,
    pub(super) pending: BTreeSet<u64>,
}

impl ProcessBatch {
    pub(super) async fn inspect(
        runtime: &dyn AgentToolRuntime,
        args: &serde_json::Value,
        output: &ToolOutput,
    ) -> Option<Self> {
        let artifact;
        let value = match output {
            ToolOutput::Inline(value) => value,
            ToolOutput::Artifact(reference) => {
                artifact = tokio::time::timeout(
                    test_reports::IO_BUDGET,
                    runtime.inspect_processes_artifact(reference),
                )
                .await
                .ok()??;
                &artifact
            }
            _ => return None,
        };
        Self::parse(args, value)
    }

    fn parse(args: &serde_json::Value, value: &serde_json::Value) -> Option<Self> {
        let rows = value["processes"].as_array()?;
        let mut expected = match args["action"].as_str()? {
            "list" => None,
            "result" => Some(BTreeSet::from([args["session_id"].as_u64()?])),
            "wait_any" | "wait_all" => Some(
                args["session_ids"]
                    .as_array()?
                    .iter()
                    .map(serde_json::Value::as_u64)
                    .collect::<Option<BTreeSet<_>>>()?,
            ),
            _ => return None,
        };
        let mut finished = BTreeMap::new();
        let mut pending = BTreeSet::new();
        for row in rows {
            let id = row["session_id"].as_u64()?;
            if id == 0
                || expected.as_mut().is_some_and(|ids| !ids.remove(&id))
                || pending.contains(&id)
                || finished.contains_key(&id)
            {
                return None;
            }
            match (row["status"].as_str()?, row.get("exit_code")) {
                ("running", None) => {
                    pending.insert(id);
                    continue;
                }
                ("succeeded", Some(code)) if code == 0 => {}
                ("failed", Some(code)) if code.as_i64().is_some_and(|v| v != 0) => {}
                ("cancelled" | "failed", None) => {}
                _ => return None,
            }
            finished.insert(id, row.clone());
        }
        if expected.is_some_and(|ids| !ids.is_empty()) {
            return None;
        }
        Some(Self { finished, pending })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_short_completion_window_is_distinct_from_an_output_poll() {
        let args = json!({"session_id": 3, "yield_time_ms": 1});
        assert!(completion_poll(&args, false));
        // A terminal defaults to output mode, even without an explicit mode.
        assert!(!completion_poll(&args, true));
        assert!(!completion_poll(
            &json!({"session_id": 3, "wait_mode": "output"}),
            false
        ));
        assert!(completion_poll(
            &json!({"session_id": 3, "wait_mode": "completion"}),
            false
        ));
    }

    #[test]
    fn only_empty_input_with_an_open_pipe_is_a_poll() {
        for args in [
            json!({"session_id":1}),
            json!({"session_id":1, "chars":"", "close_stdin":false, "wait_mode":"completion"}),
        ] {
            assert!(is_stdin_poll(&args));
        }
        for args in [
            json!({"session_id":1, "chars":"input"}),
            json!({"session_id":1, "close_stdin":true}),
            json!({"session_id":1, "chars":"", "close_stdin":true}),
            json!({"session_id":1, "chars":null}),
            json!({"session_id":1, "close_stdin":"false"}),
        ] {
            assert!(!is_stdin_poll(&args));
        }
    }

    #[test]
    fn selected_exit_rows_are_exactly_once_and_bound_to_the_wait() {
        let args = json!({"action":"wait_all","session_ids":[3,4]});
        let exit = json!({"session_id":3,"status":"succeeded","exit_code":0});
        let wait = json!({"session_id":4,"status":"running"});
        let receipt = json!({"processes":[wait,exit]});
        let valid = ProcessBatch::parse(&args, &receipt).unwrap();
        assert_eq!(valid.finished[&3], exit);
        assert_eq!(valid.pending, BTreeSet::from([4]));
        for invalid in [
            json!([exit]),
            json!([exit, exit]),
            json!([wait,{"session_id":3,"status":"succeeded","exit_code":1}]),
            json!([exit,{"session_id":5,"status":"running"}]),
        ] {
            assert!(ProcessBatch::parse(&args, &json!({"processes":invalid})).is_none());
        }
    }
}
