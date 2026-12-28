//! Deliver the committed Run history even if live telemetry outruns a subscriber.
use super::*;
use std::sync::Weak;

type Item = Result<AgentProviderStreamItem, AgentProtocolError>;

struct Subscription {
    inner: Weak<GenericInner>,
    run_id: RunId,
    last: Option<AgentEventId>,
    pending: VecDeque<Item>,
    live: Option<broadcast::Receiver<Item>>,
}

impl Subscription {
    fn catch_up(&mut self) -> Option<()> {
        let inner = self.inner.upgrade()?;
        let state = inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let run = state.runs.get(&self.run_id)?;
        // Snapshot and subscribe under the same lock used by publishers. Never
        // combine the history of a replacement Run with the original receiver.
        let next = run.sender.subscribe();
        if !self.live.as_ref()?.same_channel(&next) {
            return None;
        }
        let start = match &self.last {
            Some(id) => run.durable_events.iter().rposition(|d| &d.event_id == id)? + 1,
            None => 0,
        };
        self.live = (!run.terminal).then_some(next);
        self.pending.extend(
            run.durable_events[start..]
                .iter()
                // Live command dispositions are returned to the command caller.
                // Only a fresh attachment replays those from the full history.
                .filter(|d| !matches!(d.payload, AgentEvent::CommandDispositionRecorded { .. }))
                .map(|d| Ok(AgentProviderStreamItem::Event(Box::new(d.clone())))),
        );
        if let Some(error) = &run.checkpoint_error {
            self.pending.push_back(Err(error.clone()));
        }
        Some(())
    }

    async fn next(&mut self) -> Option<Item> {
        loop {
            let item = if let Some(item) = self.pending.pop_front() {
                item
            } else {
                match self.live.as_mut()?.recv().await {
                    Ok(item) => item,
                    Err(broadcast::error::RecvError::Closed) => return None,
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        if self.catch_up().is_some() {
                            continue;
                        }
                        self.live = None;
                        Err(AgentProtocolError::new(
                            AgentProtocolErrorCode::SequenceGap,
                            format!(
                                "Cannot recover Generic Agent stream after missing {skipped} items"
                            ),
                        ))
                    }
                }
            };
            if let Ok(AgentProviderStreamItem::Event(draft)) = &item {
                self.last = Some(draft.event_id.clone());
            }
            return Some(item);
        }
    }
}

impl InternalGenericAgentProvider {
    pub(super) fn stream_for(inner: &Arc<GenericInner>, run: &GenericRun) -> AgentProviderStream {
        let mut pending = run
            .durable_events
            .iter()
            .map(|d| Ok(AgentProviderStreamItem::Event(Box::new(d.clone()))))
            .collect::<VecDeque<_>>();
        if let Some(error) = &run.checkpoint_error {
            pending.push_back(Err(error.clone()));
        }
        let subscription = Subscription {
            inner: Arc::downgrade(inner),
            run_id: run.execution.run_id.clone(),
            last: None,
            pending,
            live: (!run.terminal).then(|| run.sender.subscribe()),
        };
        stream::unfold(subscription, |mut sub| async move {
            let item = sub.next().await?;
            Some((item, sub))
        })
        .boxed()
    }
}
