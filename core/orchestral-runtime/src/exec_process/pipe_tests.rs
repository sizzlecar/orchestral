use super::*;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::ReadBuf;
use tokio::sync::oneshot;

#[test]
fn live_polls_preserve_utf8_crossing_the_read_boundary() {
    let stream = SharedOutput::new(64);
    let bytes = "错😀".as_bytes();
    stream.push(&bytes[..2]);
    assert!(!stream.snapshot().unwrap().readable);
    assert_eq!(stream.drain().unwrap(), (String::new(), 0));
    stream.push(&bytes[2..4]);
    assert_eq!(stream.drain().unwrap(), ("错".into(), 0));
    stream.push(&bytes[4..]);
    stream.close();
    assert_eq!(stream.drain().unwrap(), ("😀".into(), 0));
}

#[test]
fn incomplete_utf8_is_flushed_at_eof_and_counts_towards_the_buffer_limit() {
    let stream = SharedOutput::new(3);
    stream.push(&[0xf0, 0x9f, 0x98]);
    assert_eq!(stream.drain().unwrap(), (String::new(), 0));
    stream.push(b"end");
    assert_eq!(stream.drain().unwrap(), ("end".into(), 3));
    stream.push(&[0xf0, 0x9f]);
    stream.close();
    assert!(stream.snapshot().unwrap().readable);
    assert_eq!(stream.drain().unwrap(), ("�".into(), 0));
    assert_eq!(stream.drain().unwrap(), (String::new(), 0));
}

/// Bytes already owned by a pipe reader whose scheduling is deliberately held
/// until after the process-exit observation. No wall-clock race is needed.
struct GatedReader {
    release: oneshot::Receiver<()>,
    bytes: &'static [u8],
    released: bool,
}

impl AsyncRead for GatedReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        destination: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if !self.released {
            match Pin::new(&mut self.release).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(())) => self.released = true,
                Poll::Ready(Err(_)) => {
                    return Poll::Ready(Err(std::io::Error::other("reader failed")))
                }
            }
        }
        let count = destination.remaining().min(self.bytes.len());
        destination.put_slice(&self.bytes[..count]);
        self.bytes = &self.bytes[count..];
        Poll::Ready(Ok(()))
    }
}

fn gated_output(
    bytes: &'static [u8],
    stop: &CancellationToken,
) -> (Arc<SharedOutput>, oneshot::Sender<()>) {
    let output = SharedOutput::new(1024);
    let (release, receiver) = oneshot::channel();
    spawn_reader(
        GatedReader {
            release: receiver,
            bytes,
            released: false,
        },
        output.clone(),
        stop.clone(),
    );
    (output, release)
}

fn exited_lifecycle() -> Arc<SessionLifecycle> {
    let lifecycle = SessionLifecycle::running();
    lifecycle
        .transition(ExecSessionStatus::Exited { exit_code: 7 })
        .unwrap();
    lifecycle
}

fn completion_options(duration: Duration) -> ExecWaitOptions {
    ExecWaitOptions {
        duration,
        mode: ExecWaitMode::Completion,
        yield_requested: CancellationToken::new(),
    }
}

#[tokio::test(start_paused = true)]
async fn foreground_idle_deadline_follows_bytes_not_eof_or_observation_time() {
    for last_write in [None, Some(0), Some(35)] {
        let stdout = SharedOutput::new(128);
        let stderr = SharedOutput::new(128);
        let lifecycle = SessionLifecycle::running();
        let options = completion_options(Duration::from_secs(120));
        let cancellation = CancellationToken::new();
        let start = tokio::time::Instant::now();
        let wait = poll_pipe_output(
            &stdout,
            &stderr,
            &lifecycle,
            Instant::now(),
            &options,
            &cancellation,
            Some(Duration::from_secs(60)),
        );
        let (result, ()) = tokio::join!(wait, async {
            if let Some(at) = last_write {
                tokio::time::sleep_until(start + Duration::from_secs(at)).await;
                stderr.push(b"progress");
            }
            tokio::time::sleep_until(start + Duration::from_secs(50)).await;
            stdout.close();
        });
        let result = result.unwrap();
        assert_eq!(start.elapsed().as_secs(), last_write.unwrap_or(0) + 60);
        assert!(result.alive);
        assert_eq!(
            result.stderr,
            if last_write.is_some() { "progress" } else { "" }
        );
    }
}

#[tokio::test(start_paused = true)]
async fn foreground_progress_preserves_exit_hard_limit_yield_and_cancel() {
    for finish in ["exit", "deadline", "yield", "cancel"] {
        let stdout = SharedOutput::new(128);
        let stderr = SharedOutput::new(128);
        let lifecycle = SessionLifecycle::running();
        let options = completion_options(Duration::from_secs(120));
        let cancellation = CancellationToken::new();
        let start = tokio::time::Instant::now();
        let wait = poll_pipe_output(
            &stdout,
            &stderr,
            &lifecycle,
            Instant::now(),
            &options,
            &cancellation,
            Some(Duration::from_secs(60)),
        );
        let (result, ()) = tokio::join!(wait, async {
            tokio::time::sleep(Duration::from_secs(40)).await;
            stdout.push(b"first");
            tokio::time::sleep(Duration::from_secs(40)).await;
            stderr.push(b"second");
            match finish {
                "exit" => {
                    stdout.close();
                    stderr.close();
                    lifecycle
                        .transition(ExecSessionStatus::Exited { exit_code: 7 })
                        .unwrap();
                }
                "yield" => options.yield_requested.cancel(),
                "cancel" => cancellation.cancel(),
                _ => {}
            }
        });
        assert_eq!(
            start.elapsed().as_secs(),
            if finish == "deadline" { 120 } else { 80 }
        );
        if finish == "cancel" {
            assert!(matches!(result, Err(ExecProcessError::Cancelled)));
            continue;
        }
        let result = result.unwrap();
        assert_eq!(result.alive, finish != "exit");
        assert_eq!(result.exit_code, (finish == "exit").then_some(7));
        assert_eq!(result.stdout, "first");
        assert_eq!(result.stderr, "second");
    }
}

#[tokio::test(start_paused = true)]
async fn pipe_waits_only_wake_for_relevant_changes() {
    for (mode, progress) in [
        (ExecWaitMode::Completion, false),
        (ExecWaitMode::Output, false),
        (ExecWaitMode::Completion, true),
    ] {
        let stdout = SharedOutput::new(128);
        let stderr = SharedOutput::new(128);
        let lifecycle = SessionLifecycle::running();
        let options = ExecWaitOptions {
            mode,
            ..completion_options(Duration::from_secs(60))
        };
        let cancellation = CancellationToken::new();
        let wait = poll_pipe_output(
            &stdout,
            &stderr,
            &lifecycle,
            Instant::now(),
            &options,
            &cancellation,
            progress.then_some(Duration::from_secs(30)),
        );
        tokio::pin!(wait);
        let mut polls = 0;
        let observed = std::future::poll_fn(|cx| {
            polls += 1;
            wait.as_mut().poll(cx)
        });
        let stdout = stdout.clone();
        let stderr = stderr.clone();
        let lifecycle = lifecycle.clone();
        let finish = tokio::spawn(async move {
            for _ in 0..10 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                if progress {
                    stdout.push(b".");
                }
            }
            stderr.push(b"last line");
            stderr.close();
            stdout.close();
            lifecycle
                .transition(ExecSessionStatus::Exited { exit_code: 12 })
                .unwrap();
        });
        let result = observed.await.unwrap();
        finish.await.unwrap();
        assert_eq!(result.stdout, if progress { ".........." } else { "" });
        assert_eq!(result.stderr, "last line");
        assert_eq!(result.exit_code, Some(12));
        assert_eq!(
            polls, 2,
            "only the initial poll and final wakeup are needed"
        );
    }
}

#[tokio::test]
async fn output_pause_after_exit_waits_for_the_last_pipe_reader() {
    for delay_stderr in [true, false] {
        let stop = CancellationToken::new();
        let (tail, release) = gated_output(b"tail", &stop);
        let ready = SharedOutput::new(1024);
        ready.push(b"ready");
        ready.close();
        let (stdout, stderr) = if delay_stderr {
            (ready, tail)
        } else {
            (tail, ready)
        };
        let lifecycle = exited_lifecycle();
        let options = ExecWaitOptions {
            mode: ExecWaitMode::Output,
            ..completion_options(Duration::from_secs(2))
        };
        let result = poll_pipe_output(
            &stdout,
            &stderr,
            &lifecycle,
            Instant::now(),
            &options,
            &stop,
            None,
        );
        tokio::pin!(result);
        // Hold one reader beyond the interactive quiet interval. The process
        // has already exited, so partial output cannot be a prompt for input.
        assert!(
            tokio::time::timeout(Duration::from_millis(125), &mut result)
                .await
                .is_err()
        );
        release.send(()).unwrap();
        let result = result.await.unwrap();
        assert_eq!(result.exit_code, Some(7));
        assert!(!result.alive);
        assert_eq!(result.stdout, if delay_stderr { "ready" } else { "tail" });
        assert_eq!(result.stderr, if delay_stderr { "tail" } else { "ready" });
    }
}

#[tokio::test]
async fn pipe_exit_waits_for_both_readers_across_poll_deadlines() {
    let stop = CancellationToken::new();
    let (stdout, release_stdout) = gated_output(b"stdout tail", &stop);
    let (stderr, release_stderr) = gated_output(b"stderr tail", &stop);
    let lifecycle = exited_lifecycle();
    let started = Instant::now();
    let cancellation = CancellationToken::new();
    let short = completion_options(Duration::from_millis(1));

    let pending = poll_pipe_output(
        &stdout,
        &stderr,
        &lifecycle,
        started,
        &short,
        &cancellation,
        None,
    )
    .await
    .unwrap();
    assert!(pending.alive, "exit cannot discard readers waiting to run");
    assert_eq!(pending.exit_code, None);
    assert!(pending.stdout.is_empty() && pending.stderr.is_empty());

    release_stdout.send(()).unwrap();
    stdout.wait_closed().await.unwrap();
    let partial = poll_pipe_output(
        &stdout,
        &stderr,
        &lifecycle,
        started,
        &short,
        &cancellation,
        None,
    )
    .await
    .unwrap();
    assert!(partial.alive, "stderr EOF is independently required");
    assert_eq!(partial.stdout, "stdout tail");
    assert!(partial.stderr.is_empty());

    release_stderr.send(()).unwrap();
    let complete = poll_pipe_output(
        &stdout,
        &stderr,
        &lifecycle,
        started,
        &completion_options(Duration::from_secs(1)),
        &cancellation,
        None,
    )
    .await
    .unwrap();
    assert!(!complete.alive);
    assert_eq!(complete.exit_code, Some(7));
    assert!(
        complete.stdout.is_empty(),
        "drained output is not duplicated"
    );
    assert_eq!(complete.stderr, "stderr tail");
}

#[tokio::test]
async fn pipe_exit_yield_preserves_unfinished_readers_for_the_next_poll() {
    let stop = CancellationToken::new();
    let (stdout, release_stdout) = gated_output(b"out", &stop);
    let (stderr, release_stderr) = gated_output(b"err", &stop);
    let lifecycle = exited_lifecycle();
    let options = completion_options(Duration::from_secs(1));
    options.yield_requested.cancel();
    let pending = poll_pipe_output(
        &stdout,
        &stderr,
        &lifecycle,
        Instant::now(),
        &options,
        &CancellationToken::new(),
        None,
    )
    .await
    .unwrap();
    assert!(pending.alive);
    assert_eq!(pending.exit_code, None);

    release_stdout.send(()).unwrap();
    release_stderr.send(()).unwrap();
    let complete = poll_pipe_output(
        &stdout,
        &stderr,
        &lifecycle,
        Instant::now(),
        &completion_options(Duration::from_secs(1)),
        &CancellationToken::new(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        (complete.stdout.as_str(), complete.stderr.as_str()),
        ("out", "err")
    );
    assert!(!complete.alive);
    assert_eq!(complete.exit_code, Some(7));
}

#[tokio::test]
async fn inherited_pipe_keeps_polls_bounded_until_explicit_reader_cleanup() {
    let stop = CancellationToken::new();
    let stdout = SharedOutput::new(1024);
    let stderr = SharedOutput::new(1024);
    let (mut inherited_writer, reader) = tokio::io::duplex(1024);
    inherited_writer.write_all(b"retained").await.unwrap();
    spawn_reader(reader, stdout.clone(), stop.clone());
    spawn_reader(tokio::io::empty(), stderr.clone(), stop.clone());
    let pending = tokio::time::timeout(
        Duration::from_secs(1),
        poll_pipe_output(
            &stdout,
            &stderr,
            &exited_lifecycle(),
            Instant::now(),
            &completion_options(Duration::from_millis(10)),
            &CancellationToken::new(),
            None,
        ),
    )
    .await
    .expect("an inherited writer cannot extend a caller's observation deadline")
    .unwrap();
    assert!(pending.alive);
    assert_eq!(pending.exit_code, None);
    assert!(
        !stop.is_cancelled(),
        "observation must not truncate a live pipe"
    );
    assert_eq!(pending.stdout, "retained");
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(1), async {
        tokio::try_join!(stdout.wait_closed(), stderr.wait_closed()).unwrap();
    })
    .await
    .expect("explicit cleanup completes both readers");
    assert!(stdout.snapshot().unwrap().closed && stderr.snapshot().unwrap().closed);
    assert!(inherited_writer.write_all(b"after closure").await.is_err());
    assert!(stdout.drain().unwrap().0.is_empty());
}

#[tokio::test]
async fn reader_error_still_completes_the_pipe_drain() {
    let stop = CancellationToken::new();
    let (stdout, release_stdout) = gated_output(b"unread", &stop);
    let (stderr, release_stderr) = gated_output(b"unread", &stop);
    drop(release_stdout);
    drop(release_stderr);
    tokio::time::timeout(Duration::from_secs(1), async {
        tokio::try_join!(stdout.wait_closed(), stderr.wait_closed()).unwrap();
    })
    .await
    .expect("I/O errors must close reader completion markers");
    assert!(stdout.snapshot().unwrap().closed && stderr.snapshot().unwrap().closed);
    assert!(!stop.is_cancelled(), "reader errors need no drain timeout");
}

#[cfg(unix)]
#[tokio::test]
async fn supervisor_keeps_an_exited_session_addressable_until_reader_completion() {
    use orchestral_core::tool_protocol::{CapabilityRequest, EffectScope, ToolOperationRisk};
    use std::collections::BTreeSet;

    let manager = ProcessSupervisor::new(1024).unwrap();
    let run_id = RunId::new("reader-completion");
    let session_id = ExecSessionId::new(1).unwrap();
    let stop = CancellationToken::new();
    let (stdout, release_stdout) = gated_output(b"retained stdout", &stop);
    let (stderr, release_stderr) = gated_output(b"retained stderr", &stop);
    // Reap a real child before making its deliberately delayed reader fixtures
    // observable, so the manager-level exit-before-drain ordering is guaranteed.
    let mut child = Command::new("/bin/sh")
        .args(["-c", "exit 7"])
        .spawn()
        .unwrap();
    assert_eq!(child.wait().await.unwrap().code(), Some(7));
    manager.sessions.lock().unwrap().insert(
        (run_id.clone(), session_id),
        ManagedSession {
            process: ManagedProcess::Pipe(Arc::new(PipeSession {
                child: AsyncMutex::new(child),
                stdin: AsyncMutex::new(None),
                stdout,
                stderr,
                stop_readers: stop,
                process_group_id: None,
                group_guard: AsyncMutex::new(None),
            })),
            lifecycle: exited_lifecycle(),
            started: Instant::now(),
            tty: false,
            operation: ToolOperationPlan {
                required_capabilities: CapabilityRequest::from_effects(BTreeSet::from([
                    EffectScope::Process,
                ])),
                risk: ToolOperationRisk::Routine,
                session_approval_scope: None,
                summary: "Observe delayed pipe readers".to_owned(),
            },
            _runtime_temp: None,
        },
    );
    let pending = manager
        .write_and_poll(
            &run_id,
            session_id,
            None,
            Duration::from_millis(1),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(pending.alive);
    assert_eq!(pending.exit_code, None);
    assert_eq!(
        manager.snapshot(&run_id, session_id).unwrap().status,
        ExecSessionStatus::Exited { exit_code: 7 }
    );
    release_stdout.send(()).unwrap();
    release_stderr.send(()).unwrap();
    let terminal = manager
        .write_and_poll(
            &run_id,
            session_id,
            Some("late input"),
            Duration::from_secs(1),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(!terminal.alive);
    assert_eq!(terminal.exit_code, Some(7));
    assert_eq!(terminal.stdout, "retained stdout");
    assert_eq!(terminal.stderr, "retained stderr");
    assert!(matches!(
        manager.snapshot(&run_id, session_id),
        Err(ExecProcessError::NotFound(_))
    ));
}
