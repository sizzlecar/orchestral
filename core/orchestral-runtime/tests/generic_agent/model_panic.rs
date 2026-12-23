#![cfg(panic = "unwind")]

use super::*;

struct PanickingBackend {
    phase: &'static str,
    calls: AtomicUsize,
}

#[async_trait]
impl ModelBackend for PanickingBackend {
    fn descriptor(&self) -> ModelDescriptor {
        ScriptedModel.descriptor()
    }

    async fn start(
        &self,
        request: ModelRequest,
        _: CancellationToken,
    ) -> Result<ModelStream, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.phase == "start" {
            panic!("private backend diagnostic");
        }
        let first = (self.phase == "after_delta").then(|| {
            Ok(ModelStreamEvent {
                request_id: request.request_id,
                event_id: ModelEventId::new("partial"),
                sequence: 1,
                payload: ModelEvent::TextDelta {
                    delta: "partial".into(),
                },
            })
        });
        let broken = stream::poll_fn(|_| panic!("private stream diagnostic"));
        Ok(Box::pin(stream::iter(first).chain(broken)))
    }
}

async fn assert_terminal_failure(phase: &'static str) {
    let model = Arc::new(PanickingBackend {
        phase,
        calls: AtomicUsize::new(0),
    });
    let provider = Arc::new(
        InternalGenericAgentProvider::new(
            model.clone(),
            GenericAgentConfig::new("internal-provider", "generic-agent"),
        )
        .unwrap(),
    );
    let controller =
        Arc::new(AgentController::new(provider, ProviderBindingRef::new("panic-binding")).unwrap());
    let client = AgentClient::new(controller.clone(), AgentSessionId::new("panic-session"));
    let handle = client
        .start_with_run_id(
            RunId::new("panic-run"),
            vec![Content::text("exercise backend failure")],
        )
        .await
        .unwrap();
    let view = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        controller.wait_for_terminal(handle.run_id()),
    )
    .await
    .expect("backend panic left Run open")
    .unwrap();
    assert_eq!(view.state.status(), AgentRunStatus::Failed);
    assert!(view.delivery.is_none());
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    let records = handle.events(0).await.unwrap();
    let failures: Vec<_> = records
        .iter()
        .filter_map(|record| match &record.event.payload {
            AgentEvent::RunFailed { failure } => Some(failure),
            _ => None,
        })
        .collect();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].code, "model_internal");
    assert!(!failures[0].retryable);
    assert!(!format!("{records:?}").contains("private "));
}

#[tokio::test]
async fn start_panic_fails_the_run() {
    assert_terminal_failure("start").await;
}

#[tokio::test]
async fn first_poll_panic_fails_the_run() {
    assert_terminal_failure("first_poll").await;
}

#[tokio::test]
async fn stream_panic_after_delta_fails_without_delivery() {
    assert_terminal_failure("after_delta").await;
}
