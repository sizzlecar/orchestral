//! Run-scoped process sessions behind the model-visible unified exec Tools.
//!
//! Pipe and PTY are execution details. Both are addressed by one integer
//! session ID and remain strictly scoped to the owning Agent Run.

mod inventory;
mod lifecycle;
pub(crate) use inventory::ProcessRecord;
#[cfg(test)]
mod pipe_tests;

pub use lifecycle::{ExecSessionEvent, ExecSessionSnapshot, ExecSessionStatus};

use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use orchestral_core::agent_protocol::wire::RunId;
use orchestral_core::tool_protocol::ToolOperationPlan;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{broadcast, Mutex as AsyncMutex, Notify};
use tokio_util::sync::CancellationToken;

use crate::pty_process::{PtyProcessId, PtyProcessManager, PtyReadOptions, PtySpawnSpec};

mod runtime_temp;
use runtime_temp::{RuntimeTempDirectory, RuntimeTempRoot};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExecSessionId(u64);

impl ExecSessionId {
    pub fn new(value: u64) -> Result<Self, ExecProcessError> {
        if value == 0 {
            return Err(ExecProcessError::Invalid(
                "exec session ID must be positive".to_owned(),
            ));
        }
        Ok(Self(value))
    }

    pub fn get(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone)]
pub struct ExecSpawnSpec {
    pub run_id: RunId,
    pub program: String,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub environment: BTreeMap<String, String>,
    pub tty: bool,
    pub backend_starts_new_session: bool,
    /// Exact Host-derived authority under which subsequent input executes.
    pub operation: ToolOperationPlan,
}

/// Streams whose beginning may already have been consumed by another poll.
pub(crate) struct PriorOutput {
    pub(crate) stdout: bool,
    pub(crate) stderr: bool,
    pub(crate) stderr_fragment_only: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecPollResult {
    pub stdout: String,
    pub stderr: String,
    pub dropped_bytes: u64,
    /// The session still needs observation, including final pipe drainage
    /// after its direct process has exited.
    pub alive: bool,
    pub exit_code: Option<i32>,
    pub wall_time_seconds: f64,
}

/// Determines whether ordinary process output ends a wait early.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecWaitMode {
    /// Return after a short pause in output, suitable for interactive prompts.
    Output,
    /// Aggregate output until exit, the wait deadline, or a Host yield request.
    Completion,
}

impl ExecWaitMode {
    /// Preserve prompt responsiveness for TTY sessions and delivered input.
    pub fn for_interaction(tty: bool, has_input: bool) -> Self {
        if tty || has_input {
            Self::Output
        } else {
            Self::Completion
        }
    }
}

/// One observation window. Ending this window never terminates the process.
#[derive(Debug, Clone)]
pub struct ExecWaitOptions {
    pub duration: Duration,
    pub mode: ExecWaitMode,
    /// Host request to return the current observation without cancelling work.
    pub yield_requested: CancellationToken,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ExecProcessError {
    #[error("invalid exec operation: {0}")]
    Invalid(String),
    #[error("exec session was not found in this Run: {0}")]
    NotFound(u64),
    #[error("exec process operation was cancelled")]
    Cancelled,
    #[error("exec process manager state is unavailable")]
    Unavailable,
    #[error("exec process I/O failed: {0}")]
    Io(String),
}

/// A single input operation. For pipes the optional final bytes and EOF
/// share the same write lock. An ordinary poll carries no operation.
#[derive(Clone, Copy)]
pub(crate) struct ExecInput<'a> {
    pub chars: &'a str,
    pub close_stdin: bool,
}

type SessionKey = (RunId, ExecSessionId);

#[derive(Clone)]
enum ManagedProcess {
    Pipe(Arc<PipeSession>),
    Pty { process_id: PtyProcessId },
}

#[derive(Clone)]
struct ManagedSession {
    process: ManagedProcess,
    lifecycle: Arc<SessionLifecycle>,
    started: Instant,
    tty: bool,
    operation: ToolOperationPlan,
    // Keep scratch files until this process and its exit watcher release them.
    _runtime_temp: Option<Arc<RuntimeTempDirectory>>,
}

use lifecycle::SessionLifecycle;

#[derive(Default)]
struct OutputState {
    stream: crate::process_output::OutputRing,
    tail: VecDeque<u8>,
    generation: u64,
    last_write: Option<tokio::time::Instant>,
    closed: bool,
}

struct OutputSnapshot {
    generation: u64,
    last_write: Option<tokio::time::Instant>,
    closed: bool,
    readable: bool,
}

const TAIL_PREVIEW_MAX_BYTES: usize = 2048;

struct SharedOutput {
    state: Mutex<OutputState>,
    changed: Notify,
    max_bytes: usize,
}

impl SharedOutput {
    fn new(max_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(OutputState::default()),
            changed: Notify::new(),
            max_bytes,
        })
    }

    fn push(&self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        if let Ok(mut state) = self.state.lock() {
            state.last_write = Some(tokio::time::Instant::now());
            for byte in bytes {
                state.stream.push(*byte, self.max_bytes);
                if state.tail.len() == TAIL_PREVIEW_MAX_BYTES {
                    state.tail.pop_front();
                }
                state.tail.push_back(*byte);
            }
            state.generation = state.generation.saturating_add(1);
        }
        self.changed.notify_waiters();
    }

    fn close(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.closed = true;
            state.generation = state.generation.saturating_add(1);
        }
        self.changed.notify_waiters();
    }

    fn snapshot(&self) -> Result<OutputSnapshot, ExecProcessError> {
        let state = self
            .state
            .lock()
            .map_err(|_| ExecProcessError::Unavailable)?;
        Ok(OutputSnapshot {
            generation: state.generation,
            last_write: state.last_write,
            closed: state.closed,
            readable: state.stream.readable(state.closed),
        })
    }

    fn tail_lines(&self) -> Result<Vec<String>, ExecProcessError> {
        let state = self
            .state
            .lock()
            .map_err(|_| ExecProcessError::Unavailable)?;
        if state.tail.is_empty() {
            return Ok(Vec::new());
        }
        let raw = state.tail.iter().copied().collect::<Vec<_>>();
        let stripped = strip_ansi_escapes::strip(&raw);
        let text = String::from_utf8_lossy(&stripped);
        let mut lines = text
            .split(['\n', '\r'])
            .map(|line| line.trim_end())
            .filter(|line| !line.trim().is_empty())
            .rev()
            .take(2)
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>();
        lines.reverse();
        Ok(lines)
    }

    fn drain(&self) -> Result<(String, u64), ExecProcessError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| ExecProcessError::Unavailable)?;
        let closed = state.closed;
        let (raw, dropped) = state.stream.drain(closed);
        Ok((String::from_utf8_lossy(&raw).into_owned(), dropped))
    }

    async fn wait_closed(&self) -> Result<(), ExecProcessError> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            // Register before inspection: EOF between inspecting and awaiting
            // must not leave the completion waiter asleep forever.
            changed.as_mut().enable();
            if self.snapshot()?.closed {
                return Ok(());
            }
            changed.await;
        }
    }
}

struct PipeSession {
    child: AsyncMutex<Child>,
    stdin: AsyncMutex<Option<ChildStdin>>,
    stdout: Arc<SharedOutput>,
    stderr: Arc<SharedOutput>,
    stop_readers: CancellationToken,
    process_group_id: Option<u32>,
    #[cfg(unix)]
    group_guard: AsyncMutex<Option<Child>>,
    #[cfg(windows)]
    job: crate::windows_process_job::ProcessJob,
}

impl PipeSession {
    fn spawn(
        spec: &ExecSpawnSpec,
        max_output_bytes: usize,
        stdin: std::process::Stdio,
    ) -> Result<Arc<Self>, ExecProcessError> {
        if spec.run_id.is_empty() || spec.program.trim().is_empty() || !spec.cwd.is_absolute() {
            return Err(ExecProcessError::Invalid(
                "exec spawn requires run/program/absolute cwd".to_owned(),
            ));
        }
        let mut command = Command::new(&spec.program);
        command
            .args(&spec.args)
            .env_clear()
            .envs(&spec.environment)
            .current_dir(&spec.cwd)
            .stdin(stdin)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        let group_guard = supervise_process_group(&mut command, spec.backend_starts_new_session)?;
        let mut child = command
            .spawn()
            .map_err(|error| ExecProcessError::Io(error.to_string()))?;
        #[cfg(windows)]
        let job = match child
            .raw_handle()
            .ok_or_else(|| std::io::Error::other("child process handle unavailable"))
            .and_then(crate::windows_process_job::ProcessJob::attach)
        {
            Ok(job) => job,
            Err(error) => {
                let _ = child.start_kill();
                return Err(ExecProcessError::Io(format!(
                    "could not supervise Windows process tree: {error}"
                )));
            }
        };
        #[cfg(unix)]
        let process_group_id = group_guard
            .as_ref()
            .and_then(Child::id)
            .or_else(|| child.id());
        #[cfg(not(unix))]
        let process_group_id = child.id();
        let stdin = child.stdin.take();
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| ExecProcessError::Io("exec stdout pipe was not created".to_owned()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| ExecProcessError::Io("exec stderr pipe was not created".to_owned()))?;
        let stdout_buffer = SharedOutput::new(max_output_bytes);
        let stderr_buffer = SharedOutput::new(max_output_bytes);
        let stop_readers = CancellationToken::new();
        spawn_reader(stdout, stdout_buffer.clone(), stop_readers.clone());
        spawn_reader(stderr, stderr_buffer.clone(), stop_readers.clone());
        Ok(Arc::new(Self {
            child: AsyncMutex::new(child),
            stdin: AsyncMutex::new(stdin),
            stdout: stdout_buffer,
            stderr: stderr_buffer,
            stop_readers,
            process_group_id,
            #[cfg(unix)]
            group_guard: AsyncMutex::new(group_guard),
            #[cfg(windows)]
            job,
        }))
    }

    async fn send(&self, input: ExecInput<'_>) -> Result<(), ExecProcessError> {
        let mut guard = self.stdin.lock().await;
        let stdin = guard
            .as_mut()
            .ok_or_else(|| ExecProcessError::Invalid("exec stdin is closed".to_owned()))?;
        if !input.chars.is_empty() {
            stdin
                .write_all(input.chars.as_bytes())
                .await
                .map_err(|error| ExecProcessError::Io(error.to_string()))?;
            stdin
                .flush()
                .await
                .map_err(|error| ExecProcessError::Io(error.to_string()))?;
        }
        if input.close_stdin {
            // Drop only the writer. Keep draining the child and its output.
            guard.take();
        }
        Ok(())
    }

    async fn poll(
        &self,
        lifecycle: &SessionLifecycle,
        started_at: Instant,
        options: &ExecWaitOptions,
        cancellation: &CancellationToken,
        idle_limit: Option<Duration>,
    ) -> Result<ExecPollResult, ExecProcessError> {
        poll_pipe_output(
            &self.stdout,
            &self.stderr,
            lifecycle,
            started_at,
            options,
            cancellation,
            idle_limit,
        )
        .await
    }

    async fn terminate(&self) {
        // The terminal transition interrupts in-flight sends. A suspended
        // caller can still hold the writer lock until it is polled or dropped.
        // Reaping the child must not depend on that caller making progress.
        if let Ok(mut stdin) = self.stdin.try_lock() {
            stdin.take();
        }
        let mut child = self.child.lock().await;
        terminate_process_group(self.process_group_id);
        #[cfg(windows)]
        self.job.terminate();
        let _ = child.start_kill();
        let _ = child.wait().await;
        self.stop_readers.cancel();
        let _ = tokio::join!(self.stdout.wait_closed(), self.stderr.wait_closed());
    }
}

impl Drop for PipeSession {
    fn drop(&mut self) {
        // Reader tasks must not outlive their owning session and retain pipe
        // handles when the supervisor itself is dropped.
        self.stop_readers.cancel();
    }
}

async fn poll_pipe_output(
    stdout: &SharedOutput,
    stderr: &SharedOutput,
    lifecycle: &SessionLifecycle,
    started_at: Instant,
    options: &ExecWaitOptions,
    cancellation: &CancellationToken,
    idle_limit: Option<Duration>,
) -> Result<ExecPollResult, ExecProcessError> {
    let wait = options.duration;
    let idle_limit = idle_limit.filter(|_| options.mode == ExecWaitMode::Completion);
    let started = tokio::time::Instant::now();
    let settle = Duration::from_millis(50).min(wait);
    let mut observed = (u64::MAX, u64::MAX);
    let mut last_change = started;
    let exit_code = loop {
        if cancellation.is_cancelled() {
            return Err(ExecProcessError::Cancelled);
        }
        // Create each listener before inspecting its state. notify_waiters
        // reaches existing Notified futures even before their first poll.
        let out_changed = stdout.changed.notified();
        let err_changed = stderr.changed.notified();
        let status_changed = lifecycle.changed.notified();
        let status = lifecycle.status()?;
        let exit_code = match &status {
            ExecSessionStatus::Running => None,
            ExecSessionStatus::Exited { exit_code } => Some(*exit_code),
            ExecSessionStatus::Terminated => return Err(ExecProcessError::Cancelled),
            ExecSessionStatus::Failed { message } => {
                return Err(ExecProcessError::Io(message.clone()))
            }
        };
        let stdout_state = stdout.snapshot()?;
        let stderr_state = stderr.snapshot()?;
        let generation = (stdout_state.generation, stderr_state.generation);
        if generation != observed {
            observed = generation;
            last_change = tokio::time::Instant::now();
        }
        if exit_code.is_some() && stdout_state.closed && stderr_state.closed {
            break exit_code;
        }
        let remaining = wait.saturating_sub(started.elapsed());
        // Completion waits can sleep through output bursts. At the idle deadline,
        // consult the actual write times. EOF changes generation but adds no bytes.
        let pause = if exit_code.is_none()
            && options.mode == ExecWaitMode::Output
            && (stdout_state.readable || stderr_state.readable)
        {
            remaining.min(settle.saturating_sub(last_change.elapsed()))
        } else if let Some(idle) = idle_limit {
            let latest = stdout_state.last_write.max(stderr_state.last_write);
            let progress = latest.unwrap_or(started).max(started);
            remaining.min(idle.saturating_sub(progress.elapsed()))
        } else {
            remaining
        };
        if options.yield_requested.is_cancelled() || pause.is_zero() {
            // Exit alone is not a terminal observation: stdout/stderr
            // readers may still own bytes that have not reached the buffers.
            // Keep this session addressable across deadlines and yields.
            break None;
        }
        // Readers accumulate progress independently. A completion wait only
        // needs stream notifications once exit is known and EOF is pending.
        let watch_streams = options.mode == ExecWaitMode::Output || exit_code.is_some();
        tokio::select! {
            _ = cancellation.cancelled() => return Err(ExecProcessError::Cancelled),
            _ = options.yield_requested.cancelled() => {},
            _ = out_changed, if watch_streams => {},
            _ = err_changed, if watch_streams => {},
            _ = status_changed => {},
            _ = tokio::time::sleep(pause) => {},
        }
    };
    let (stdout, stdout_dropped) = stdout.drain()?;
    let (stderr, stderr_dropped) = stderr.drain()?;
    Ok(ExecPollResult {
        stdout,
        stderr,
        dropped_bytes: stdout_dropped.saturating_add(stderr_dropped),
        alive: exit_code.is_none(),
        exit_code,
        wall_time_seconds: started_at.elapsed().as_secs_f64(),
    })
}

fn spawn_reader<R>(mut reader: R, output: Arc<SharedOutput>, stop: CancellationToken)
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut chunk = [0_u8; 8192];
        loop {
            let read = tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                read = reader.read(&mut chunk) => read,
            };
            match read {
                Ok(0) => break,
                Ok(count) => output.push(&chunk[..count]),
                Err(_) => break,
            }
        }
        output.close();
    });
}

const PROCESS_EVENT_BUFFER: usize = 256;
const PROCESS_WATCH_INTERVAL: Duration = Duration::from_millis(20);

/// Run-scoped owner and observer for pipe and PTY execution resources.
pub struct ProcessSupervisor {
    records: Mutex<BTreeMap<SessionKey, ProcessRecord>>,
    sessions: Mutex<BTreeMap<SessionKey, ManagedSession>>,
    next_session_id: AtomicU64,
    pty: Arc<PtyProcessManager>,
    max_output_bytes: usize,
    events: broadcast::Sender<ExecSessionEvent>,
    runtime_temp_root: Arc<RuntimeTempRoot>,
    runtime_temps: Mutex<BTreeMap<RunId, Arc<RuntimeTempDirectory>>>,
}

impl ProcessSupervisor {
    pub fn new(max_output_bytes: usize) -> Result<Self, ExecProcessError> {
        Self::with_temp_root(max_output_bytes, RuntimeTempRoot::temporary()?)
    }

    /// Use a stable, private Host directory so execution policy identities can
    /// survive Host restart. The root must be outside all workspace roots.
    /// Its parent must already exist; Run children are exclusively created.
    pub fn new_with_runtime_temp_root(
        max_output_bytes: usize,
        root: impl AsRef<std::path::Path>,
    ) -> Result<Self, ExecProcessError> {
        Self::with_temp_root(max_output_bytes, RuntimeTempRoot::open(root.as_ref())?)
    }

    fn with_temp_root(
        max_output_bytes: usize,
        runtime_temp_root: RuntimeTempRoot,
    ) -> Result<Self, ExecProcessError> {
        if max_output_bytes == 0 {
            return Err(ExecProcessError::Invalid(
                "exec output limit must be positive".to_owned(),
            ));
        }
        let pty = PtyProcessManager::new(max_output_bytes, Duration::from_secs(10 * 60))
            .map_err(|error| ExecProcessError::Io(error.to_string()))?;
        let (events, _) = broadcast::channel(PROCESS_EVENT_BUFFER);
        Ok(Self {
            sessions: Mutex::new(BTreeMap::new()),
            records: Mutex::new(BTreeMap::new()),
            next_session_id: AtomicU64::new(1),
            pty: Arc::new(pty),
            max_output_bytes,
            events,
            runtime_temp_root: Arc::new(runtime_temp_root),
            runtime_temps: Mutex::new(BTreeMap::new()),
        })
    }

    /// Host policy and exec Tool restrictions must explicitly grant read/write
    /// access to this root. Each dispatched sandbox receives only its Run child.
    pub fn runtime_temp_root(&self) -> &std::path::Path {
        self.runtime_temp_root.path()
    }

    pub(crate) fn runtime_temp_path(&self, run_id: &RunId) -> PathBuf {
        self.runtime_temp_root.run_path(run_id)
    }

    pub(crate) fn prepare_runtime_temp(
        self: &Arc<Self>,
        run_id: &RunId,
        run_cancellation: CancellationToken,
    ) -> Result<PathBuf, ExecProcessError> {
        if run_cancellation.is_cancelled() {
            return Err(ExecProcessError::Cancelled);
        }
        let mut directories = self
            .runtime_temps
            .lock()
            .map_err(|_| ExecProcessError::Unavailable)?;
        if let Some(directory) = directories.get(run_id) {
            return Ok(directory.path().to_owned());
        }
        let directory = self.runtime_temp_root.create_run(run_id)?;
        let path = directory.path().to_owned();
        directories.insert(run_id.clone(), directory);
        let manager = Arc::downgrade(self);
        let run_id = run_id.clone();
        tokio::spawn(async move {
            run_cancellation.cancelled().await;
            if let Some(manager) = manager.upgrade() {
                let _ = manager.close_run(&run_id).await;
            }
        });
        Ok(path)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<ExecSessionEvent> {
        self.events.subscribe()
    }

    pub async fn spawn(&self, spec: ExecSpawnSpec) -> Result<ExecSessionId, ExecProcessError> {
        self.spawn_with_stdin(spec, std::process::Stdio::piped())
            .await
    }

    /// A pipe that nobody writes to can keep readers waiting indefinitely.
    /// Select the input source at spawn so children see the correct file type.
    /// Interactive terminal sessions always get their own PTY.
    pub(crate) async fn spawn_with_stdin(
        &self,
        spec: ExecSpawnSpec,
        stdin: std::process::Stdio,
    ) -> Result<ExecSessionId, ExecProcessError> {
        self.spawn_named(spec, stdin, None).await
    }

    pub(crate) async fn spawn_named(
        &self,
        spec: ExecSpawnSpec,
        stdin: std::process::Stdio,
        label: Option<&str>,
    ) -> Result<ExecSessionId, ExecProcessError> {
        spec.operation
            .validate_shape()
            .map_err(|error| ExecProcessError::Invalid(error.message))?;
        let session_id = ExecSessionId::new(self.next_session_id.fetch_add(1, Ordering::Relaxed))?;
        let lifecycle = SessionLifecycle::running();
        let started = Instant::now();
        let process = if spec.tty {
            let process_id = PtyProcessId::new(format!("exec-{}", session_id.get()))
                .map_err(|error| ExecProcessError::Invalid(error.to_string()))?;
            let pty_spec = PtySpawnSpec {
                run_id: spec.run_id.clone(),
                process_id: process_id.clone(),
                program: spec.program.clone(),
                args: spec.args.clone(),
                cwd: spec.cwd.clone(),
                environment: spec.environment.clone(),
                rows: 24,
                cols: 120,
            };
            let pty = self.pty.clone();
            tokio::task::spawn_blocking(move || pty.create(pty_spec))
                .await
                .map_err(|error| ExecProcessError::Io(error.to_string()))?
                .map_err(|error| ExecProcessError::Io(error.to_string()))?;
            ManagedProcess::Pty { process_id }
        } else {
            ManagedProcess::Pipe(PipeSession::spawn(&spec, self.max_output_bytes, stdin)?)
        };
        let session = ManagedSession {
            process,
            lifecycle,
            started,
            tty: spec.tty,
            operation: spec.operation,
            _runtime_temp: self
                .runtime_temps
                .lock()
                .map_err(|_| ExecProcessError::Unavailable)?
                .get(&spec.run_id)
                .cloned(),
        };
        let key = (spec.run_id, session_id);
        {
            let mut sessions = self
                .sessions
                .lock()
                .map_err(|_| ExecProcessError::Unavailable)?;
            self.register_record(&key, &session, label, &sessions)?;
            sessions.insert(key.clone(), session.clone());
        }
        publish_session_event(&self.events, &key, &session, &self.pty);
        spawn_exit_watcher(key, session, self.pty.clone(), self.events.clone());
        Ok(session_id)
    }

    /// Use output waits for TTY/input interactions and completion waits for
    /// empty pipe observations. The duration bounds this observation only.
    pub async fn write_and_poll(
        &self,
        run_id: &RunId,
        session_id: ExecSessionId,
        input: Option<&str>,
        wait: Duration,
        cancellation: &CancellationToken,
    ) -> Result<ExecPollResult, ExecProcessError> {
        let tty = self.snapshot(run_id, session_id)?.tty;
        self.write_and_poll_with_options(
            run_id,
            session_id,
            input,
            ExecWaitOptions {
                duration: wait,
                mode: ExecWaitMode::for_interaction(tty, input.is_some_and(|v| !v.is_empty())),
                yield_requested: CancellationToken::new(),
            },
            cancellation,
        )
        .await
    }

    /// Observe one existing session with an explicit wait strategy. Yielding
    /// preserves both the process and its Run-scoped authority.
    pub async fn write_and_poll_with_options(
        &self,
        run_id: &RunId,
        session_id: ExecSessionId,
        input: Option<&str>,
        options: ExecWaitOptions,
        cancellation: &CancellationToken,
    ) -> Result<ExecPollResult, ExecProcessError> {
        let input = input.map(|chars| ExecInput {
            chars,
            close_stdin: false,
        });
        self.poll_with_stream_position(run_id, session_id, input, options, cancellation, None)
            .await
            .map(|(result, _)| result)
    }

    /// Return the same chunk plus whether earlier polls may already have
    /// consumed stdout or stderr. No stream contents are retained for this purpose.
    /// A pipe completion wait may return early after `idle_limit` of silence.
    /// Writes on either stream refresh only that limit, never `options.duration`.
    pub(crate) async fn poll_with_stream_position(
        &self,
        run_id: &RunId,
        session_id: ExecSessionId,
        input: Option<ExecInput<'_>>,
        options: ExecWaitOptions,
        cancellation: &CancellationToken,
        idle_limit: Option<Duration>,
    ) -> Result<(ExecPollResult, PriorOutput), ExecProcessError> {
        if options.duration.is_zero() {
            return Err(ExecProcessError::Invalid(
                "exec poll duration must be positive".to_owned(),
            ));
        }
        if cancellation.is_cancelled() {
            return Err(ExecProcessError::Cancelled);
        }
        let session = self.session(run_id, session_id)?;
        // Subscribe before checking the status. Closing the Run must also
        // release a pending writer when the child isn't reading its pipe.
        let status_changed = session.lifecycle.changed.notified();
        if session.tty && input.is_some_and(|input| input.close_stdin) {
            return Err(ExecProcessError::Invalid(
                "close_stdin requires a pipe".to_owned(),
            ));
        }
        let requested_input = input.filter(|input| input.close_stdin || !input.chars.is_empty());
        let input_to_deliver = if requested_input.is_some() {
            match session.lifecycle.status()? {
                ExecSessionStatus::Running => requested_input,
                // A process can exit after exec_command reports it as alive but
                // before the model's follow-up write arrives. Preserve the
                // terminal observation instead of turning that normal race into
                // a Tool failure.
                ExecSessionStatus::Exited { .. } => None,
                ExecSessionStatus::Terminated => return Err(ExecProcessError::Cancelled),
                ExecSessionStatus::Failed { message } => return Err(ExecProcessError::Io(message)),
            }
        } else {
            None
        };
        let result = match &session.process {
            ManagedProcess::Pipe(process) => {
                if let Some(input) = input_to_deliver {
                    // A cancelled write may have delivered a prefix. Drop the
                    // write without retrying it. Guarded non-idempotent tools
                    // journal post-dispatch cancellation as an unknown effect.
                    let sent = tokio::select! {
                        biased;
                        _ = cancellation.cancelled() => return Err(ExecProcessError::Cancelled),
                        _ = status_changed => Ok(()),
                        result = process.send(input) => result,
                    };
                    if let Err(error) = sent {
                        if !matches!(
                            session.lifecycle.status()?,
                            ExecSessionStatus::Exited { .. }
                        ) {
                            return Err(error);
                        }
                    }
                }
                process
                    .poll(
                        &session.lifecycle,
                        session.started,
                        &options,
                        cancellation,
                        idle_limit,
                    )
                    .await?
            }
            ManagedProcess::Pty { process_id } => {
                if let Some(input) = input_to_deliver {
                    let pty = self.pty.clone();
                    let run_id = run_id.clone();
                    let process_id = process_id.clone();
                    let input = input.chars.to_owned();
                    tokio::task::spawn_blocking(move || pty.send(&run_id, &process_id, &input))
                        .await
                        .map_err(|error| ExecProcessError::Io(error.to_string()))?
                        .map_err(|error| ExecProcessError::Io(error.to_string()))?;
                }
                let pty = self.pty.clone();
                let run_id = run_id.clone();
                let process_id = process_id.clone();
                let cancellation = cancellation.clone();
                let read = tokio::task::spawn_blocking(move || {
                    pty.read_with_options(
                        &run_id,
                        &process_id,
                        PtyReadOptions {
                            timeout: options.duration,
                            settle: match options.mode {
                                ExecWaitMode::Output => {
                                    Duration::from_millis(50).min(options.duration)
                                }
                                ExecWaitMode::Completion => options.duration,
                            },
                            yield_requested: options.yield_requested,
                        },
                        &cancellation,
                    )
                })
                .await
                .map_err(|error| ExecProcessError::Io(error.to_string()))?
                .map_err(|error| match error {
                    crate::pty_process::PtyProcessError::Cancelled => ExecProcessError::Cancelled,
                    error => ExecProcessError::Io(error.to_string()),
                })?;
                ExecPollResult {
                    stdout: read.output,
                    stderr: String::new(),
                    dropped_bytes: read.dropped_bytes,
                    alive: read.alive,
                    exit_code: read.exit_code,
                    wall_time_seconds: session.started.elapsed().as_secs_f64(),
                }
            }
        };
        // A gap may have affected either stream. Advance both positions in
        // one operation so concurrent polls cannot each see a fresh stream.
        const OUT: u8 = 1;
        const ERR: u8 = 2;
        const ERR_LINE_OR_COUNT: u8 = 4;
        let mut streams = 0;
        if !result.stdout.is_empty() || result.dropped_bytes != 0 {
            streams |= OUT;
        }
        if !result.stderr.is_empty() || result.dropped_bytes != 0 {
            streams |= ERR;
        }
        // A complete Rust or unittest report includes a numeric count.
        // Remember if stderr could contain one, including across arbitrary
        // poll boundaries. Never retain bytes or reset history on an empty read.
        if result.dropped_bytes != 0
            || result
                .stderr
                .bytes()
                .any(|b| b.is_ascii_digit() || matches!(b, b'\r' | b'\n'))
        {
            streams |= ERR_LINE_OR_COUNT;
        }
        let prior = session
            .lifecycle
            .streams_started
            .fetch_or(streams, Ordering::Relaxed);
        let continued = PriorOutput {
            stdout: prior & OUT != 0,
            stderr: prior & ERR != 0,
            stderr_fragment_only: prior & (ERR | ERR_LINE_OR_COUNT) == ERR,
        };
        if !result.alive {
            if let Some(exit_code) = result.exit_code {
                transition_session(
                    &self.events,
                    &(run_id.clone(), session_id),
                    &session,
                    &self.pty,
                    ExecSessionStatus::Exited { exit_code },
                )?;
            }
            self.remove_finished(run_id, session_id, &session).await;
        }
        Ok((result, continued))
    }

    pub async fn close(
        &self,
        run_id: &RunId,
        session_id: ExecSessionId,
    ) -> Result<(), ExecProcessError> {
        let session = self
            .sessions
            .lock()
            .map_err(|_| ExecProcessError::Unavailable)?
            .remove(&(run_id.clone(), session_id))
            .ok_or(ExecProcessError::NotFound(session_id.get()))?;
        transition_session(
            &self.events,
            &(run_id.clone(), session_id),
            &session,
            &self.pty,
            ExecSessionStatus::Terminated,
        )?;
        self.terminate_session(run_id, session).await;
        Ok(())
    }

    pub async fn close_run(&self, run_id: &RunId) -> Result<usize, ExecProcessError> {
        let owned = {
            let mut sessions = self
                .sessions
                .lock()
                .map_err(|_| ExecProcessError::Unavailable)?;
            self.records
                .lock()
                .map_err(|_| ExecProcessError::Unavailable)?
                .retain(|(owner, _), _| owner != run_id);
            let keys = sessions
                .keys()
                .filter(|(owner, _)| owner == run_id)
                .cloned()
                .collect::<Vec<_>>();
            keys.into_iter()
                .filter_map(|key| sessions.remove(&key).map(|session| (key, session)))
                .collect::<Vec<_>>()
        };
        let count = owned.len();
        for (key, session) in owned {
            transition_session(
                &self.events,
                &key,
                &session,
                &self.pty,
                ExecSessionStatus::Terminated,
            )?;
            self.terminate_session(run_id, session).await;
        }
        self.runtime_temps
            .lock()
            .map_err(|_| ExecProcessError::Unavailable)?
            .remove(run_id);
        Ok(count)
    }

    pub fn list(&self, run_id: &RunId) -> Result<Vec<ExecSessionId>, ExecProcessError> {
        let sessions = self
            .sessions
            .lock()
            .map_err(|_| ExecProcessError::Unavailable)?;
        let mut active = Vec::new();
        for ((owner, session_id), session) in sessions.iter() {
            if owner == run_id && session.lifecycle.status()? == ExecSessionStatus::Running {
                active.push(*session_id);
            }
        }
        Ok(active)
    }

    pub fn snapshot(
        &self,
        run_id: &RunId,
        session_id: ExecSessionId,
    ) -> Result<ExecSessionSnapshot, ExecProcessError> {
        let session = self.session(run_id, session_id)?;
        session_snapshot(&(run_id.clone(), session_id), &session, &self.pty)
    }

    pub fn operation_plan(
        &self,
        run_id: &RunId,
        session_id: ExecSessionId,
    ) -> Result<ToolOperationPlan, ExecProcessError> {
        Ok(self.session(run_id, session_id)?.operation)
    }

    fn session(
        &self,
        run_id: &RunId,
        session_id: ExecSessionId,
    ) -> Result<ManagedSession, ExecProcessError> {
        self.sessions
            .lock()
            .map_err(|_| ExecProcessError::Unavailable)?
            .get(&(run_id.clone(), session_id))
            .cloned()
            .ok_or(ExecProcessError::NotFound(session_id.get()))
    }

    async fn remove_finished(
        &self,
        run_id: &RunId,
        session_id: ExecSessionId,
        session: &ManagedSession,
    ) {
        if let Ok(mut sessions) = self.sessions.lock() {
            if sessions.remove(&(run_id.clone(), session_id)).is_none() {
                return;
            }
        }
        // A normal, fully drained exit may have intentionally left a
        // detached background job. Disarm the guard before closing its pipe.
        #[cfg(unix)]
        if let ManagedProcess::Pipe(process) = &session.process {
            if let Some(mut guard) = process.group_guard.lock().await.take() {
                if let Some(mut input) = guard.stdin.take() {
                    let _ = input.write_all(b"\n").await;
                }
                let _ = guard.wait().await;
            }
        }
        if let ManagedProcess::Pty { process_id } = &session.process {
            let process_id = process_id.clone();
            let pty = self.pty.clone();
            let run_id = run_id.clone();
            let _ = tokio::task::spawn_blocking(move || pty.close(&run_id, &process_id)).await;
        }
    }

    async fn terminate_session(&self, run_id: &RunId, session: ManagedSession) {
        match session {
            ManagedSession {
                process: ManagedProcess::Pipe(process),
                ..
            } => process.terminate().await,
            ManagedSession {
                process: ManagedProcess::Pty { process_id },
                ..
            } => {
                let pty = self.pty.clone();
                let run_id = run_id.clone();
                let _ = tokio::task::spawn_blocking(move || pty.close(&run_id, &process_id)).await;
            }
        }
    }
}

fn session_recent_output(
    run_id: &RunId,
    session: &ManagedSession,
    pty: &PtyProcessManager,
) -> (u64, Vec<String>) {
    match &session.process {
        ManagedProcess::Pipe(process) => {
            let stdout_gen = process.stdout.snapshot().map_or(0, |s| s.generation);
            let stderr_gen = process.stderr.snapshot().map_or(0, |s| s.generation);
            let mut combined = process.stdout.tail_lines().unwrap_or_default();
            combined.extend(process.stderr.tail_lines().unwrap_or_default());
            if combined.len() > 2 {
                combined.drain(..combined.len() - 2);
            }
            (stdout_gen.wrapping_add(stderr_gen), combined)
        }
        ManagedProcess::Pty { process_id } => {
            pty.output_tail(run_id, process_id).unwrap_or_default()
        }
    }
}

fn session_snapshot(
    (run_id, session_id): &SessionKey,
    session: &ManagedSession,
    pty: &PtyProcessManager,
) -> Result<ExecSessionSnapshot, ExecProcessError> {
    let (_, recent_output) = session_recent_output(run_id, session, pty);
    Ok(ExecSessionSnapshot {
        run_id: run_id.clone(),
        session_id: *session_id,
        tty: session.tty,
        status: session.lifecycle.status()?,
        operation: session.operation.clone(),
        wall_time_seconds: session.started.elapsed().as_secs_f64(),
        recent_output,
    })
}

fn publish_session_event(
    events: &broadcast::Sender<ExecSessionEvent>,
    key: &SessionKey,
    session: &ManagedSession,
    pty: &PtyProcessManager,
) {
    if let Ok(snapshot) = session_snapshot(key, session, pty) {
        let _ = events.send(ExecSessionEvent { snapshot });
    }
}

fn transition_session(
    events: &broadcast::Sender<ExecSessionEvent>,
    key: &SessionKey,
    session: &ManagedSession,
    pty: &PtyProcessManager,
    status: ExecSessionStatus,
) -> Result<bool, ExecProcessError> {
    let changed = session.lifecycle.transition(status)?;
    if changed {
        publish_session_event(events, key, session, pty);
    }
    Ok(changed)
}

// A pipe child supports async exit notification. Coalesce output bursts for
// the UI independently, so a quiet child needs neither polling nor previews.
async fn watch_pipe(
    process: &PipeSession,
    session: &ManagedSession,
    key: &SessionKey,
    pty: &PtyProcessManager,
    events: &broadcast::Sender<ExecSessionEvent>,
) -> Result<Option<i32>, String> {
    let closed = session.lifecycle.changed.notified();
    if session
        .lifecycle
        .status()
        .map_err(|e| e.to_string())?
        .is_terminal()
    {
        return Ok(None);
    }
    // close/close_run transition the lifecycle before taking the child
    // lock. Dropping the wait future releases that lock for termination.
    let exit = async { process.child.lock().await.wait().await };
    tokio::pin!(closed, exit);
    let mut previous = (0, 0);
    let mut next_preview = tokio::time::Instant::now();
    loop {
        let out_changed = process.stdout.changed.notified();
        let err_changed = process.stderr.changed.notified();
        let current = (
            process.stdout.snapshot().map_or(0, |s| s.generation),
            process.stderr.snapshot().map_or(0, |s| s.generation),
        );
        tokio::select! {
            biased;
            _ = &mut closed => return Ok(None),
            status = &mut exit => {
                return status.map(|s| Some(exit_status_code(&s))).map_err(|e| e.to_string());
            }
            _ = out_changed, if current == previous => {},
            _ = err_changed, if current == previous => {},
            _ = tokio::time::sleep_until(next_preview), if current != previous => {
                previous = current;
                publish_session_event(events, key, session, pty);
                next_preview = tokio::time::Instant::now() + PROCESS_WATCH_INTERVAL;
            }
        }
    }
}

fn spawn_exit_watcher(
    key: SessionKey,
    session: ManagedSession,
    pty: Arc<PtyProcessManager>,
    events: broadcast::Sender<ExecSessionEvent>,
) {
    tokio::spawn(async move {
        let mut last_output_gen = 0_u64;
        loop {
            if session
                .lifecycle
                .status()
                .is_ok_and(|status| status.is_terminal())
            {
                return;
            }
            let observed = match &session.process {
                ManagedProcess::Pipe(process) => {
                    match watch_pipe(process, &session, &key, &pty, &events).await {
                        Ok(None) => return,
                        result => result,
                    }
                }
                ManagedProcess::Pty { process_id } => {
                    let (output_gen, _) = session_recent_output(&key.0, &session, &pty);
                    if output_gen != last_output_gen {
                        last_output_gen = output_gen;
                        publish_session_event(&events, &key, &session, &pty);
                    }
                    let pty = pty.clone();
                    let run_id = key.0.clone();
                    let process_id = process_id.clone();
                    match tokio::task::spawn_blocking(move || pty.status(&run_id, &process_id))
                        .await
                    {
                        Ok(result) => result.map_err(|error| error.to_string()),
                        Err(error) => Err(error.to_string()),
                    }
                }
            };
            match observed {
                Ok(Some(exit_code)) => {
                    let _ = transition_session(
                        &events,
                        &key,
                        &session,
                        &pty,
                        ExecSessionStatus::Exited { exit_code },
                    );
                    if let ManagedProcess::Pipe(process) = &session.process {
                        // On a normal exit a descendant can still need EOF to
                        // close its output. The writer sees the transition above.
                        process.stdin.lock().await.take();
                    }
                    return;
                }
                Ok(None) => {}
                Err(message) => {
                    let _ = transition_session(
                        &events,
                        &key,
                        &session,
                        &pty,
                        ExecSessionStatus::Failed { message },
                    );
                    match &session.process {
                        ManagedProcess::Pipe(process) => process.terminate().await,
                        ManagedProcess::Pty { process_id } => {
                            let pty = pty.clone();
                            let run_id = key.0.clone();
                            let process_id = process_id.clone();
                            let _ = tokio::task::spawn_blocking(move || {
                                pty.close(&run_id, &process_id)
                            })
                            .await;
                        }
                    }
                    return;
                }
            }
            tokio::time::sleep(PROCESS_WATCH_INTERVAL).await;
        }
    });
}

fn exit_status_code(status: &ExitStatus) -> i32 {
    status.code().unwrap_or(-1)
}

/// Start the group leader before the command. The only writer of its private
/// pipe belongs to this Host. Even SIGKILL closes that writer, so the leader
/// can stop its own group without looking up a potentially reused PID.
/// No command text, workspace directory, or user environment enters the guard.
#[cfg(unix)]
fn supervise_process_group(
    command: &mut Command,
    backend_starts_new_session: bool,
) -> Result<Option<Child>, ExecProcessError> {
    if backend_starts_new_session {
        // Bubblewrap creates a new session and sets --die-with-parent.
        return Ok(None);
    }
    let guard = Command::new("/bin/sh")
        .args(["-c", "IFS= read -r line || kill -KILL 0"])
        .env_clear()
        .current_dir("/")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .process_group(0)
        .spawn()
        .map_err(|error| {
            ExecProcessError::Io(format!("could not supervise exec group: {error}"))
        })?;
    let group = guard
        .id()
        .and_then(|id| i32::try_from(id).ok())
        .ok_or_else(|| ExecProcessError::Io("exec group leader has no process ID".to_owned()))?;
    command.process_group(group);
    Ok(Some(guard))
}

#[cfg(unix)]
fn terminate_process_group(process_group_id: Option<u32>) {
    if let Some(process_group_id) = process_group_id.filter(|id| *id <= i32::MAX as u32) {
        // SAFETY: the guard or sandbox owns a dedicated process group.
        unsafe {
            libc::kill(-(process_group_id as i32), libc::SIGKILL);
        }
    }
}

#[cfg(not(unix))]
fn terminate_process_group(_process_group_id: Option<u32>) {}
