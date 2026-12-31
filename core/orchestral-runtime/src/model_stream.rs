use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures_util::{stream, FutureExt, StreamExt};
use orchestral_core::model_protocol::{
    ModelBackend, ModelError, ModelErrorCode, ModelEvent, ModelRequest, ModelStream,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Contain unwinding at the adapter boundary. Never poll a failed stream
/// again, retry an ambiguously billed call, or expose its panic payload.
pub(crate) async fn open(
    backend: &dyn ModelBackend,
    request: ModelRequest,
    cancellation: CancellationToken,
) -> Result<ModelStream, ModelError> {
    let limit = std::panic::catch_unwind(AssertUnwindSafe(|| backend.stream_progress_timeout()))
        .map_err(|_| {
            ModelError::new(
                ModelErrorCode::Internal,
                "model backend panicked resolving stream timeout",
            )
        })?;
    let progress = limit.map(|limit| Progress {
        limit,
        since: Instant::now(),
        cancellation: cancellation.clone(),
    });
    let start =
        AssertUnwindSafe(async { backend.start(request, cancellation).await }).catch_unwind();
    // One budget covers opening the request and receiving its first content.
    // Getting headers or an initial Usage event does not restart the clock.
    let stream = match &progress {
        Some(timer) => timer.wait(start).await?,
        None => start.await,
    }
    .map_err(|_| ModelError::new(ModelErrorCode::Internal, "model backend panicked at start"))??;
    let stream = AssertUnwindSafe(stream)
        .catch_unwind()
        .map(|item| {
            item.unwrap_or_else(|_| {
                Err(ModelError::new(
                    ModelErrorCode::Internal,
                    "model backend panicked during streaming",
                ))
            })
        })
        .boxed();
    Ok(match progress {
        Some(timer) => timer.watch(stream),
        None => stream,
    })
}

/// Per-attempt timer above the wire decoder. Both callers pass a child token
/// scoped to this generation. A timeout must never cancel the parent Run.
struct Progress {
    limit: Duration,
    since: Instant,
    cancellation: CancellationToken,
}

impl Progress {
    async fn wait<T>(&self, future: impl std::future::Future<Output = T>) -> Result<T, ModelError> {
        let deadline = self
            .since
            .checked_add(self.limit)
            .filter(|_| !self.limit.is_zero())
            .ok_or_else(|| ModelError::invalid_request("invalid stream progress timeout"))?;
        tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => return Err(ModelError::new(
                ModelErrorCode::Cancelled, "model request cancelled",
            )),
            _ = tokio::time::sleep_until(deadline) => {}
            result = future => {
                // An always-ready stream may not yield to the timer driver.
                if Instant::now() < deadline {
                    return Ok(result);
                }
            }
        }
        self.cancellation.cancel();
        Err(ModelError::new(
            ModelErrorCode::Unavailable,
            format!(
                "model progress timeout after {}s without output",
                self.limit.as_secs_f64()
            ),
        )
        .with_details(serde_json::json!({
            "kind": "model_progress_timeout",
            "timeout_ms": self.limit.as_millis(),
        })))
    }

    fn watch(self, stream: ModelStream) -> ModelStream {
        stream::unfold(Some((self, stream)), |state| async move {
            let (mut timer, mut stream) = state?;
            let event = match timer.wait(stream.next()).await {
                Err(error) | Ok(Some(Err(error))) => return Some((Err(error), None)),
                Ok(None) => return None,
                Ok(Some(Ok(event))) => event,
            };
            match &event.payload {
                ModelEvent::Finish { .. } => return Some((Ok(event), None)),
                ModelEvent::ToolCallStart { .. } | ModelEvent::ToolCallEnd { .. } => {
                    timer.since = Instant::now();
                }
                ModelEvent::TextDelta { delta }
                | ModelEvent::ReasoningSummaryDelta { delta }
                | ModelEvent::ToolCallArgumentsDelta { delta, .. }
                    if !delta.is_empty() =>
                {
                    timer.since = Instant::now();
                }
                _ => {}
            }
            Some((Ok(event), Some((timer, stream))))
        })
        .boxed()
    }
}

#[cfg(test)]
mod tests;
