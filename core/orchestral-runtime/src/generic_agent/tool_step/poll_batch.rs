use super::*;
use crate::tools::GuardedWriteStdinExecutor;
use std::future::Future;
use tokio::time::Instant;

// Independent processes already overlap. Give their serial exit polls one
// window sized to the longest request. Never shorten an input, a sample or
// a second observation of the same process.
pub(super) fn deadline(
    calls: &[(PendingModelToolCall, serde_json::Value)],
    pending_exits: &BTreeSet<u64>,
    maximum_ms: Option<u64>,
) -> Option<Instant> {
    if calls.len() < 2 || calls.len() > pending_exits.len() {
        return None;
    }
    let mut sessions = BTreeSet::new();
    let mut window = Duration::ZERO;
    for (call, args) in calls {
        let session = args["session_id"].as_u64()?;
        if call.name != "write_stdin"
            // An omitted wait mode on an interactive terminal can mean
            // "sample output". Require the Run's noninteractive launch receipt.
            || !pending_exits.contains(&session)
            || !verification::is_stdin_poll(args)
            || !verification::completion_poll(args, false)
            || !sessions.insert(session)
        {
            return None;
        }
        window = window.max(GuardedWriteStdinExecutor::completion_wait(args, maximum_ms));
    }
    Instant::now().checked_add(window)
}

pub(super) async fn observe(
    inner: &GenericInner,
    round: u64,
    invocation: &ToolInvocation,
    deadline: Option<Instant>,
    poll_yield: CancellationToken,
    dispatch: impl Future<Output = GuardedToolResult>,
) -> GuardedToolResult {
    if invocation.tool_id.as_str() != WRITE_STDIN_ID
        || !verification::is_stdin_poll(&invocation.arguments)
    {
        return dispatch.await;
    }
    let Some(session) = invocation.arguments["session_id"].as_u64() else {
        return dispatch.await;
    };

    // A yield asks only this poll for its current observation. It cannot
    // interrupt the batch, cancel the process or drop an in-flight dispatch.
    let observe = async {
        tokio::pin!(dispatch);
        if let Some(end) = deadline {
            if let Ok(result) = tokio::time::timeout_at(end, &mut dispatch).await {
                return result;
            }
            poll_yield.cancel();
        }
        dispatch.await
    };
    tokio::pin!(observe);
    tokio::select! {
        biased;
        result = &mut observe => result,
        _ = tokio::time::sleep(Duration::from_secs(1)) => {
            let run_id = &invocation.run_id;
            publish_telemetry(inner, run_id, AgentTelemetryEnvelope {
                telemetry_id: TelemetryId::new(format!(
                    "generic-{}-wait-{round}-{}", run_id.as_str(), invocation.call_id.as_str()
                )),
                run_id: run_id.clone(),
                provider_seq: None,
                payload: AgentTelemetry::ProgressReported {
                    message: format!("Waiting for terminal #{session}"),
                    fraction: None,
                },
            });
            observe.await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn call(name: &str, args: serde_json::Value) -> (PendingModelToolCall, serde_json::Value) {
        (
            PendingModelToolCall {
                call_id: ModelToolCallId::new("call"),
                name: name.into(),
                arguments: args.to_string(),
                extensions: Default::default(),
                ended: true,
            },
            args,
        )
    }

    #[tokio::test(start_paused = true)]
    async fn only_distinct_noninteractive_exit_polls_share_the_longest_bounded_wait() {
        let pending = BTreeSet::from([1, 2]);
        let first = || {
            call(
                "write_stdin",
                json!({"session_id": 1, "yield_time_ms": 250}),
            )
        };
        assert!(deadline(&[first()], &pending, None).is_none());
        for other in [
            first(),
            call("write_stdin", json!({"session_id": 3})),
            call("write_stdin", json!({"session_id": 2, "chars": "x"})),
            call("write_stdin", json!({"session_id": 2, "close_stdin": true})),
            call(
                "write_stdin",
                json!({"session_id": 2, "wait_mode": "output"}),
            ),
            call("other", json!({"session_id": 2})),
        ] {
            assert!(deadline(&[first(), other], &pending, None).is_none());
        }
        let calls = [
            first(),
            call(
                "write_stdin",
                json!({"session_id": 2, "yield_time_ms": 400}),
            ),
        ];
        let now = Instant::now();
        assert_eq!(
            deadline(&calls, &pending, None),
            Some(now + Duration::from_millis(400))
        );
        assert_eq!(
            deadline(&calls, &pending, Some(300)),
            Some(now + Duration::from_millis(300))
        );
    }
}
