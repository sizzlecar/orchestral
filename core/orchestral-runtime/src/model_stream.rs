use std::panic::AssertUnwindSafe;

use futures_util::{FutureExt, StreamExt};
use orchestral_core::model_protocol::{
    ModelBackend, ModelError, ModelErrorCode, ModelRequest, ModelStream,
};
use tokio_util::sync::CancellationToken;

/// Contain unwinding at the adapter boundary. Never poll a failed stream
/// again, retry an ambiguously billed call, or expose its panic payload.
pub(crate) async fn open(
    backend: &dyn ModelBackend,
    request: ModelRequest,
    cancellation: CancellationToken,
) -> Result<ModelStream, ModelError> {
    let stream = AssertUnwindSafe(async { backend.start(request, cancellation).await })
        .catch_unwind()
        .await
        .map_err(|_| {
            ModelError::new(ModelErrorCode::Internal, "model backend panicked at start")
        })??;
    Ok(AssertUnwindSafe(stream)
        .catch_unwind()
        .map(|item| {
            item.unwrap_or_else(|_| {
                Err(ModelError::new(
                    ModelErrorCode::Internal,
                    "model backend panicked during streaming",
                ))
            })
        })
        .boxed())
}
