//! Read-only process receipts. Retain the bounded buffers and lifecycle, never
//! a child, a writable handle, authority to send input, or a runtime directory.
use super::*;

#[derive(Clone)]
enum Streams {
    Pipe(Arc<SharedOutput>, Arc<SharedOutput>),
    Pty(crate::pty_process::PtyTranscript),
}

#[derive(Clone)]
pub(crate) struct ProcessRecord {
    pub(crate) id: ExecSessionId,
    pub(crate) label: String,
    lifecycle: Arc<SessionLifecycle>,
    started: Instant,
    streams: Option<Streams>,
}

impl ProcessRecord {
    pub(crate) fn elapsed(&self) -> f64 {
        self.lifecycle
            .ended
            .get()
            .copied()
            .unwrap_or_else(Instant::now)
            .saturating_duration_since(self.started)
            .as_secs_f64()
    }

    // An OS exit is not a final result until both reader tasks have
    // delivered their tails. Observing this state never drains a stream.
    pub(crate) fn status(&self) -> Result<ExecSessionStatus, ExecProcessError> {
        let status = self.lifecycle.status()?;
        if matches!(status, ExecSessionStatus::Exited { .. }) {
            let closed = match &self.streams {
                Some(Streams::Pipe(out, err)) => out.snapshot()?.closed && err.snapshot()?.closed,
                Some(Streams::Pty(tty)) => tty.eof.is_cancelled(),
                None => true,
            };
            if !closed {
                return Ok(ExecSessionStatus::Running);
            }
        }
        Ok(status)
    }

    pub(crate) async fn wait(&self) -> Result<(), ExecProcessError> {
        // Subscribe before inspecting. A late waiter sees a terminal snapshot
        // even after the incremental reader has reaped and removed the process.
        let changed = self.lifecycle.changed.notified();
        if self.lifecycle.status()? == ExecSessionStatus::Running {
            changed.await;
        }
        if matches!(self.lifecycle.status()?, ExecSessionStatus::Exited { .. }) {
            match &self.streams {
                Some(Streams::Pipe(out, err)) => {
                    tokio::try_join!(out.wait_closed(), err.wait_closed())?;
                }
                Some(Streams::Pty(tty)) => tty.eof.cancelled().await,
                None => {}
            }
        }
        Ok(())
    }

    pub(crate) fn available(&self) -> bool {
        self.streams.is_some()
    }

    pub(crate) fn output(&self) -> Result<(String, String, u64), ExecProcessError> {
        match &self.streams {
            Some(Streams::Pipe(out, err)) => {
                let (stdout, a) = out.retained()?;
                let (stderr, b) = err.retained()?;
                Ok((stdout, stderr, a.saturating_add(b)))
            }
            Some(Streams::Pty(tty)) => {
                let (text, dropped) = tty
                    .retained()
                    .map_err(|e| ExecProcessError::Io(e.to_string()))?;
                Ok((text, String::new(), dropped))
            }
            None => Err(ExecProcessError::Invalid(
                "Process output expired; use the original tool receipt".into(),
            )),
        }
    }
}

impl SharedOutput {
    fn retained(&self) -> Result<(String, u64), ExecProcessError> {
        let state = self
            .state
            .lock()
            .map_err(|_| ExecProcessError::Unavailable)?;
        let (bytes, dropped) = state.stream.retained(state.closed);
        drop(state);
        Ok((String::from_utf8_lossy(&bytes).into_owned(), dropped))
    }
}

impl ProcessSupervisor {
    pub(super) fn register_record(
        &self,
        key: &SessionKey,
        session: &ManagedSession,
        label: Option<&str>,
        sessions: &BTreeMap<SessionKey, ManagedSession>,
    ) -> Result<(), ExecProcessError> {
        let streams = match &session.process {
            ManagedProcess::Pipe(p) => Streams::Pipe(p.stdout.clone(), p.stderr.clone()),
            ManagedProcess::Pty { process_id } => Streams::Pty(
                self.pty
                    .transcript(&key.0, process_id)
                    .map_err(|e| ExecProcessError::Io(e.to_string()))?,
            ),
        };
        let mut records = self
            .records
            .lock()
            .map_err(|_| ExecProcessError::Unavailable)?;
        // An exited but unobserved background job can precede dozens of
        // foreground calls. Never discard its first completion receipt.
        let mut retained = 0;
        for (id, record) in records.iter_mut().rev() {
            if id.0 == key.0 && record.available() && !sessions.contains_key(id) {
                retained += 1;
                if retained > 32 {
                    record.streams = None;
                }
            }
        }
        records.insert(
            key.clone(),
            ProcessRecord {
                id: key.1,
                label: label
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("Command {}", key.1.get())),
                lifecycle: session.lifecycle.clone(),
                started: session.started,
                streams: Some(streams),
            },
        );
        Ok(())
    }

    // The completed record remains queryable. Treat a wait as the final
    // observation so it does not retain a process group guard or PTY handle.
    pub(crate) async fn release_observed_exit(&self, owner: &RunId, session_id: ExecSessionId) {
        if let Ok(session) = self.session(owner, session_id) {
            self.remove_finished(owner, session_id, &session).await;
        }
    }

    pub(crate) fn process_records(
        &self,
        owner: &RunId,
        selected: &[ExecSessionId],
    ) -> Result<Vec<ProcessRecord>, ExecProcessError> {
        let records = self
            .records
            .lock()
            .map_err(|_| ExecProcessError::Unavailable)?;
        if selected.is_empty() {
            return Ok(records
                .iter()
                .filter(|((run, _), _)| run == owner)
                .map(|(_, r)| r.clone())
                .collect());
        }
        selected
            .iter()
            .map(|id| {
                records
                    .get(&(owner.clone(), *id))
                    .cloned()
                    .ok_or(ExecProcessError::NotFound(id.get()))
            })
            .collect()
    }
}
