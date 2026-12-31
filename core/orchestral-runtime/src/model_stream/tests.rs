use super::*;
use orchestral_core::model_protocol::{
    ModelEventId, ModelFinishReason, ModelRequestId, ModelStreamEvent, ModelToolCallId, ModelUsage,
};
use tokio::time::{advance, sleep};

fn timer(parent: &CancellationToken) -> Progress {
    Progress {
        limit: Duration::from_secs(1),
        since: Instant::now(),
        cancellation: parent.child_token(),
    }
}

// Leave the stream open even after the last supplied event.
fn events(items: impl IntoIterator<Item = ModelEvent>) -> ModelStream {
    let items = items
        .into_iter()
        .enumerate()
        .map(|(i, payload)| {
            Ok(ModelStreamEvent {
                request_id: ModelRequestId::new("request"),
                event_id: ModelEventId::new(format!("event-{i}")),
                sequence: i as u64 + 1,
                payload,
            })
        })
        .collect::<Vec<_>>();
    stream::iter(items).chain(stream::pending()).boxed()
}

#[tokio::test(start_paused = true)]
async fn opening_and_metadata_share_the_first_output_deadline() {
    let run = CancellationToken::new();
    let progress = timer(&run);
    let attempt = progress.cancellation.clone();
    let start = progress.since;
    progress
        .wait(sleep(Duration::from_millis(600)))
        .await
        .unwrap();
    let mut model = progress.watch(events([
        ModelEvent::Usage {
            usage: ModelUsage::default(),
        },
        ModelEvent::Continuation {
            namespace: "opaque".into(),
            value: serde_json::json!(1),
        },
    ]));
    model.next().await.unwrap().unwrap();
    advance(Duration::from_millis(300)).await;
    model.next().await.unwrap().unwrap();
    let error = model.next().await.unwrap().unwrap_err();
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    assert_eq!(error.code, ModelErrorCode::Unavailable);
    assert_eq!(error.details["kind"], "model_progress_timeout");
    assert_eq!(error.details["timeout_ms"], 1000);
    assert!(!error.retryable);
    assert!(attempt.is_cancelled());
    assert!(!run.is_cancelled());
    assert!(model.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn output_and_tool_progress_renew_the_budget_until_one_finish() {
    let run = CancellationToken::new();
    let call_id = ModelToolCallId::new("tool");
    let output = [
        ModelEvent::ReasoningSummaryDelta {
            delta: "summary".into(),
        },
        ModelEvent::TextDelta {
            delta: "text".into(),
        },
        ModelEvent::ToolCallStart {
            call_id: call_id.clone(),
            name: "tool".into(),
            extensions: Default::default(),
        },
        ModelEvent::ToolCallArgumentsDelta {
            call_id: call_id.clone(),
            delta: "{}".into(),
        },
        ModelEvent::ToolCallEnd { call_id },
        ModelEvent::Finish {
            reason: ModelFinishReason::ToolCalls,
        },
    ];
    let mut model = timer(&run).watch(events(output.clone()));
    for expected in output {
        advance(Duration::from_millis(700)).await;
        assert_eq!(model.next().await.unwrap().unwrap().payload, expected);
    }
    assert!(model.next().await.is_none());
    assert!(!run.is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn partial_output_stalls_and_cancellation_wins_at_the_deadline() {
    for cancel in [false, true] {
        let run = CancellationToken::new();
        let mut model = timer(&run).watch(events([ModelEvent::TextDelta {
            delta: "partial".into(),
        }]));
        advance(Duration::from_millis(700)).await;
        model.next().await.unwrap().unwrap();
        let last = Instant::now();
        if cancel {
            advance(Duration::from_secs(1)).await;
            run.cancel();
        }
        let error = model.next().await.unwrap().unwrap_err();
        assert_eq!(last.elapsed(), Duration::from_secs(1));
        assert_eq!(
            error.code,
            if cancel {
                ModelErrorCode::Cancelled
            } else {
                ModelErrorCode::Unavailable
            }
        );
        assert!(model.next().await.is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn a_stalled_start_aborts_only_the_current_attempt() {
    let run = CancellationToken::new();
    let progress = timer(&run);
    let error = progress
        .wait(std::future::pending::<()>())
        .await
        .unwrap_err();
    assert_eq!(error.code, ModelErrorCode::Unavailable);
    assert_eq!(progress.since.elapsed(), progress.limit);
    assert!(progress.cancellation.is_cancelled());
    assert!(!run.is_cancelled());
}
