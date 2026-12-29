//! Run-local, non-consuming process queries. The ordinary write_stdin path
//! owns input and incremental reads; these actions never acquire that authority.
use super::*;
use crate::exec_process::ProcessRecord;
use futures_util::{stream::FuturesUnordered, StreamExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Query {
    List,
    Result,
    WaitAny,
    WaitAll,
}

pub(super) struct Observation {
    query: Query,
    ids: Vec<ExecSessionId>,
}

impl Observation {
    pub(super) fn parse(args: &Value) -> Result<Option<Self>, ToolOutcome> {
        let invalid = |reason| rejected("exec_query_invalid", reason);
        let Some(action) = args.get("action") else {
            if args.get("session_ids").is_some() {
                return Err(invalid("Use session_ids with wait_any or wait_all"));
            }
            return Ok(None);
        };
        if ["chars", "close_stdin", "wait_mode"]
            .iter()
            .any(|key| args.get(key).is_some())
        {
            return Err(invalid(
                "Process observations cannot send input or set wait_mode",
            ));
        }
        let query = match action.as_str() {
            Some("list") => Query::List,
            Some("result") => Query::Result,
            Some("wait_any") => Query::WaitAny,
            Some("wait_all") => Query::WaitAll,
            _ => return Err(invalid("Unknown process observation")),
        };
        let parse_id = |value: &Value| {
            value
                .as_u64()
                .and_then(|v| ExecSessionId::new(v).ok())
                .ok_or_else(|| invalid("Expected a positive integer session ID"))
        };
        let mut ids = Vec::new();
        if matches!(query, Query::WaitAny | Query::WaitAll) {
            let selected = args["session_ids"]
                .as_array()
                .filter(|ids| (1..=16).contains(&ids.len()))
                .ok_or_else(|| invalid("Select 1–16 session_ids to wait for"))?;
            for value in selected {
                let id = parse_id(value)?;
                if ids.contains(&id) {
                    return Err(invalid("Select each session only once"));
                }
                ids.push(id);
            }
        } else if args.get("session_ids").is_some() {
            return Err(invalid("Only wait_any or wait_all accepts session_ids"));
        }
        if query == Query::Result {
            ids.push(parse_id(&args["session_id"])?);
        } else if args.get("session_id").is_some() {
            return Err(invalid(
                "Only result accepts a single session_id with action",
            ));
        }
        Ok(Some(Self { query, ids }))
    }

    pub(super) fn summary(&self) -> String {
        match self.query {
            Query::List => "List process sessions in this run".to_owned(),
            Query::Result => format!("Read retained output from process {}", self.ids[0].get()),
            Query::WaitAny | Query::WaitAll => {
                let mode = if self.query == Query::WaitAny {
                    "any"
                } else {
                    "all"
                };
                let ids = self
                    .ids
                    .iter()
                    .map(|id| id.get().to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("Wait for {mode} of processes {ids}")
            }
        }
    }

    pub(super) async fn execute(
        self,
        executor: &GuardedWriteStdinExecutor,
        execution: &GuardedToolExecution,
    ) -> Result<Value, ExecProcessError> {
        let invocation = &execution.invocation;
        let records = executor
            .manager
            .process_records(&invocation.run_id, &self.ids)?;
        let bounds = execution.effective_policy.bounds();
        if matches!(self.query, Query::WaitAny | Query::WaitAll) {
            let limit = invocation
                .arguments
                .get("yield_time_ms")
                .and_then(Value::as_u64)
                .into_iter()
                .chain(bounds.max_timeout_ms)
                .min()
                .map(Duration::from_millis);
            let window = limit
                .or_else(|| {
                    execution
                        .deadline
                        .map(|d| d.saturating_duration_since(tokio::time::Instant::now()))
                })
                .map(|d| observation_window(d, execution.deadline));
            wait_for(
                self.query,
                &records,
                window,
                &execution.cancellation,
                &execution.yield_requested,
            )
            .await?;
        }
        let budget = executor
            .output_budget
            .capture(invocation, bounds.max_output_bytes);
        let per_session = budget / records.len().max(1);
        let mut rows = Vec::with_capacity(records.len());
        for record in records {
            let output = (self.query != Query::List).then_some(per_session);
            let row = receipt(&record, output)?;
            if self.query != Query::List && row.get("exit_code").is_some() {
                executor
                    .manager
                    .release_observed_exit(&invocation.run_id, record.id)
                    .await;
            }
            rows.push(row);
        }
        Ok(json!({"processes": rows}))
    }
}

async fn wait_for(
    query: Query,
    records: &[ProcessRecord],
    duration: Option<Duration>,
    cancellation: &tokio_util::sync::CancellationToken,
    yield_requested: &tokio_util::sync::CancellationToken,
) -> Result<(), ExecProcessError> {
    let mut waits = records
        .iter()
        .map(ProcessRecord::wait)
        .collect::<FuturesUnordered<_>>();
    let wait = async {
        while let Some(completed) = waits.next().await {
            completed?;
            if query == Query::WaitAny {
                break;
            }
        }
        Ok::<_, ExecProcessError>(())
    };
    // One explicit/Host deadline covers the selection. Without either
    // deadline, only an actual completion, cancellation or steer wakes us.
    let deadline = async {
        match duration {
            Some(time) => tokio::time::sleep(time).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(ExecProcessError::Cancelled),
        result = wait => result,
        _ = yield_requested.cancelled() => Ok(()),
        _ = deadline => Ok(()),
    }
}

fn receipt(record: &ProcessRecord, budget: Option<usize>) -> Result<Value, ExecProcessError> {
    let status = record.status()?;
    let state = match &status {
        ExecSessionStatus::Running => "running",
        ExecSessionStatus::Exited { exit_code: 0 } => "succeeded",
        ExecSessionStatus::Terminated => "cancelled",
        ExecSessionStatus::Exited { .. } | ExecSessionStatus::Failed { .. } => "failed",
    };
    let id = record.id.get();
    let mut row = json!({
        "session_id":id, "label":record.label, "status":state,
        "wall_time_seconds":record.elapsed()
    });
    let code = match status {
        ExecSessionStatus::Exited { exit_code } => {
            row["exit_code"] = json!(exit_code);
            Some(exit_code)
        }
        ExecSessionStatus::Failed { message } => {
            row["error"] = json!(message);
            None
        }
        _ => None,
    };
    if !record.available() {
        row["truncated"] = json!(true);
        row["output_expired"] = json!(true);
        return Ok(row);
    }
    row["output_ref"] = json!({"action":"result","session_id":id});
    if let Some(limit) = budget {
        let (out, err, dropped) = record.output()?;
        if let Some(summary) =
            crate::process_output::cargo::cargo_summary(&out, &err, dropped > 0, code)
        {
            row["test_summary"] = summary;
        }
        let (stdout, stderr, omitted) = bounded_streams(&out, &err, limit);
        let missing = dropped.saturating_add(omitted);
        row["stdout"] = json!(stdout);
        row["stderr"] = json!(stderr);
        row["truncated"] = json!(missing != 0);
        row["dropped_bytes"] = json!(missing);
    }
    Ok(row)
}

pub(super) fn attach_summary(
    output: &mut Value,
    manager: &ProcessSupervisor,
    run_id: &orchestral_core::agent_protocol::wire::RunId,
    session: ExecSessionId,
) {
    let Some(exit_code) = output["exit_code"]
        .as_i64()
        .and_then(|v| i32::try_from(v).ok())
    else {
        return;
    };
    let Ok(records) = manager.process_records(run_id, &[session]) else {
        return;
    };
    let Ok((out, err, dropped)) = records[0].output() else {
        return;
    };
    if let Some(summary) =
        crate::process_output::cargo::cargo_summary(&out, &err, dropped > 0, Some(exit_code))
    {
        output["test_summary"] = summary;
        // Foreground calls usually have no session_id after exit. Preserve
        // their identity for subsequent non-consuming receipt queries.
        output["test_summary"]["process_id"] = json!(session.get());
    }
}

pub(super) fn output_schema() -> Value {
    json!({"type":"object","oneOf":[exec_output_schema(),{
        "type":"object","required":["processes"],"additionalProperties":false,
        "properties":{"processes":{"type":"array","items":{
            "type":"object","required":["session_id","label","status","wall_time_seconds"],
            "properties":{
                "session_id":{"type":"integer","minimum":1},
                "label":{"type":"string"},
                "status":{"enum":["running","succeeded","failed","cancelled"]},
                "wall_time_seconds":{"type":"number"},
                "exit_code":{"type":"integer"},
                "stdout":{"type":"string"},"stderr":{"type":"string"},
                "truncated":{"type":"boolean"},"dropped_bytes":{"type":"integer"},
                "output_expired":{"type":"boolean"},"error":{"type":"string"},
                "output_ref":{"type":"object"},"test_summary":{"type":"object"}
            },
            "additionalProperties":false
        }}}
    }]})
}

#[cfg(test)]
mod tests;
