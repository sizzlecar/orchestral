//! Run-scoped PTY process ownership for guarded Agent Tools.
//!
//! A PTY process is an execution resource, not an Agent Session. Handles are
//! scoped by `RunId`; callers cannot address another Run's process by name.

use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use orchestral_core::agent_protocol::wire::RunId;
use portable_pty::{native_pty_system, CommandBuilder, PtySize};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PtyProcessId(String);

impl PtyProcessId {
    pub fn new(value: impl Into<String>) -> Result<Self, PtyProcessError> {
        let value = value.into();
        if value.trim().is_empty() {
            return Err(PtyProcessError::Invalid(
                "PTY process ID must not be empty".to_owned(),
            ));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for PtyProcessId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone)]
pub struct PtySpawnSpec {
    pub run_id: RunId,
    pub process_id: PtyProcessId,
    pub program: String,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub environment: BTreeMap<String, String>,
    pub rows: u16,
    pub cols: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PtyReadResult {
    pub output: String,
    pub dropped_bytes: u64,
    pub alive: bool,
    pub exit_code: Option<i32>,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PtyProcessError {
    #[error("invalid PTY operation: {0}")]
    Invalid(String),
    #[error("PTY process already exists in this Run: {0}")]
    Conflict(PtyProcessId),
    #[error("PTY process was not found in this Run: {0}")]
    NotFound(PtyProcessId),
    #[error("PTY process operation was cancelled")]
    Cancelled,
    #[error("PTY process manager state is unavailable")]
    Unavailable,
    #[error("PTY process I/O failed: {0}")]
    Io(String),
}

type ProcessKey = (RunId, PtyProcessId);

/// Bounded observation of a PTY without changing the process lifetime.
#[derive(Debug, Clone)]
pub struct PtyReadOptions {
    pub timeout: Duration,
    pub settle: Duration,
    /// Return buffered output when the Host needs to process new input.
    pub yield_requested: CancellationToken,
}

struct PtyOutputBuffer {
    stream: crate::process_output::OutputRing,
    eof: CancellationToken,
    tail: VecDeque<u8>,
    generation: u64,
    closed: bool,
}

const PTY_TAIL_PREVIEW_MAX_BYTES: usize = 2048;

impl PtyOutputBuffer {
    fn new() -> Self {
        Self {
            stream: Default::default(),
            eof: CancellationToken::new(),
            tail: VecDeque::new(),
            generation: 0,
            closed: false,
        }
    }

    fn push_bounded(&mut self, bytes: &[u8], max_bytes: usize) {
        for byte in bytes {
            self.stream.push(*byte, max_bytes);
            if self.tail.len() == PTY_TAIL_PREVIEW_MAX_BYTES {
                self.tail.pop_front();
            }
            self.tail.push_back(*byte);
        }
        self.generation = self.generation.saturating_add(1);
    }

    fn drain(&mut self) -> (Vec<u8>, u64) {
        self.stream.drain(self.closed)
    }

    fn tail_preview(&self) -> (u64, Vec<String>) {
        if self.tail.is_empty() {
            return (self.generation, Vec::new());
        }
        let raw = self.tail.iter().copied().collect::<Vec<_>>();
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
        (self.generation, lines)
    }
}

type SharedOutput = Arc<(Mutex<PtyOutputBuffer>, Condvar)>;

#[derive(Clone)]
pub(crate) struct PtyTranscript {
    output: SharedOutput,
    pub(crate) eof: CancellationToken,
}

impl PtyTranscript {
    pub(crate) fn retained(&self) -> Result<(String, u64), PtyProcessError> {
        let buffer = self
            .output
            .0
            .lock()
            .map_err(|_| PtyProcessError::Unavailable)?;
        let (raw, dropped) = buffer.stream.retained(buffer.closed);
        drop(buffer);
        let bytes = strip_ansi_escapes::strip(&raw);
        Ok((String::from_utf8_lossy(&bytes).replace('\r', ""), dropped))
    }
}

struct PtyProcess {
    writer: Option<Box<dyn Write + Send>>,
    // Reader/writer clones own pipes on Windows, not the ConPTY itself.
    #[cfg(windows)]
    master: Option<Box<dyn portable_pty::MasterPty + Send>>,
    child: Box<dyn portable_pty::Child + Send + Sync>,
    #[cfg(unix)]
    process_group_id: Option<u32>,
    #[cfg(windows)]
    job: crate::windows_process_job::ProcessJob,
    output: SharedOutput,
    last_activity: Instant,
    reader_thread: Option<std::thread::JoinHandle<()>>,
}

impl PtyProcess {
    fn spawn(spec: &PtySpawnSpec, max_output_bytes: usize) -> Result<Self, PtyProcessError> {
        if spec.run_id.is_empty()
            || spec.program.trim().is_empty()
            || !spec.cwd.is_absolute()
            || spec.rows == 0
            || spec.cols == 0
        {
            return Err(PtyProcessError::Invalid(
                "PTY spawn requires run/program/absolute cwd and positive dimensions".to_owned(),
            ));
        }
        let pty_pair = native_pty_system()
            .openpty(PtySize {
                rows: spec.rows,
                cols: spec.cols,
                pixel_width: 0,
                pixel_height: 0,
            })
            .map_err(|error| PtyProcessError::Io(error.to_string()))?;
        let mut command = CommandBuilder::new(&spec.program);
        command.args(&spec.args);
        command.cwd(&spec.cwd);
        command.env_clear();
        for (key, value) in &spec.environment {
            command.env(key, value);
        }
        #[allow(unused_mut)]
        let mut child = pty_pair
            .slave
            .spawn_command(command)
            .map_err(|error| PtyProcessError::Io(error.to_string()))?;
        #[cfg(unix)]
        let process_group_id = child.process_id();
        #[cfg(windows)]
        let job = match child
            .as_raw_handle()
            .ok_or_else(|| std::io::Error::other("PTY process handle unavailable"))
            .and_then(crate::windows_process_job::ProcessJob::attach)
        {
            Ok(job) => job,
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(PtyProcessError::Io(format!(
                    "could not supervise Windows PTY process tree: {error}"
                )));
            }
        };
        #[allow(unused_mut)]
        let mut writer = pty_pair
            .master
            .take_writer()
            .map_err(|error| PtyProcessError::Io(error.to_string()))?;
        // portable-pty creates ConPTY with INHERIT_CURSOR. This new virtual
        // terminal starts at row/column one; answer its startup cursor query
        // before polling output, otherwise the child waits indefinitely.
        #[cfg(windows)]
        {
            writer
                .write_all(b"\x1b[1;1R")
                .and_then(|()| writer.flush())
                .map_err(|error| PtyProcessError::Io(error.to_string()))?;
        }
        let mut reader = pty_pair
            .master
            .try_clone_reader()
            .map_err(|error| PtyProcessError::Io(error.to_string()))?;
        let output = Arc::new((Mutex::new(PtyOutputBuffer::new()), Condvar::new()));
        let reader_output = output.clone();
        let reader_thread = std::thread::spawn(move || {
            let mut chunk = [0_u8; 4096];
            loop {
                match reader.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(count) => {
                        let (buffer, changed) = &*reader_output;
                        if let Ok(mut buffer) = buffer.lock() {
                            buffer.push_bounded(&chunk[..count], max_output_bytes);
                            changed.notify_all();
                        } else {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
            let (buffer, changed) = &*reader_output;
            if let Ok(mut buffer) = buffer.lock() {
                buffer.closed = true;
                buffer.eof.cancel();
                buffer.generation = buffer.generation.saturating_add(1);
                changed.notify_all();
            }
        });
        Ok(Self {
            writer: Some(writer),
            #[cfg(windows)]
            master: Some(pty_pair.master),
            child,
            #[cfg(unix)]
            process_group_id,
            #[cfg(windows)]
            job,
            output,
            last_activity: Instant::now(),
            reader_thread: Some(reader_thread),
        })
    }

    fn send(&mut self, input: &str) -> Result<(), PtyProcessError> {
        if input.is_empty() {
            return Err(PtyProcessError::Invalid(
                "PTY input must not be empty".to_owned(),
            ));
        }
        if self
            .child
            .try_wait()
            .map_err(|error| PtyProcessError::Io(error.to_string()))?
            .is_some()
        {
            return Err(PtyProcessError::Io(
                "PTY process has already exited".to_owned(),
            ));
        }
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| PtyProcessError::Io("PTY writer is closed".to_owned()))?;
        writer
            .write_all(input.as_bytes())
            .and_then(|_| writer.flush())
            .map_err(|error| PtyProcessError::Io(error.to_string()))?;
        self.last_activity = Instant::now();
        Ok(())
    }

    fn status(&mut self) -> Result<Option<i32>, PtyProcessError> {
        self.child
            .try_wait()
            .map(|status| status.map(|status| status.exit_code() as i32))
            .map_err(|error| PtyProcessError::Io(error.to_string()))
    }

    fn terminate(&mut self) {
        self.writer.take();
        #[cfg(windows)]
        self.job.terminate();
        #[cfg(unix)]
        if let Some(process_group_id) = self
            .process_group_id
            .filter(|process_group_id| *process_group_id <= i32::MAX as u32)
        {
            // portable-pty establishes the child as a session leader, so its
            // PID is also the process-group ID. Kill the whole tree.
            unsafe {
                libc::kill(-(process_group_id as i32), libc::SIGKILL);
            }
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        #[cfg(windows)]
        self.master.take();
        if let Some(reader_thread) = self.reader_thread.take() {
            let _ = reader_thread.join();
        }
        let (buffer, changed) = &*self.output;
        if let Ok(mut buffer) = buffer.lock() {
            buffer.closed = true;
            buffer.eof.cancel();
            changed.notify_all();
        }
    }
}

impl Drop for PtyProcess {
    fn drop(&mut self) {
        self.terminate();
    }
}

pub struct PtyProcessManager {
    processes: Mutex<BTreeMap<ProcessKey, Arc<Mutex<PtyProcess>>>>,
    max_output_bytes: usize,
    idle_timeout: Duration,
}

impl PtyProcessManager {
    pub fn new(max_output_bytes: usize, idle_timeout: Duration) -> Result<Self, PtyProcessError> {
        if max_output_bytes == 0 || idle_timeout.is_zero() {
            return Err(PtyProcessError::Invalid(
                "PTY output and idle limits must be positive".to_owned(),
            ));
        }
        Ok(Self {
            processes: Mutex::new(BTreeMap::new()),
            max_output_bytes,
            idle_timeout,
        })
    }

    pub fn create(&self, spec: PtySpawnSpec) -> Result<PtyProcessId, PtyProcessError> {
        let key = (spec.run_id.clone(), spec.process_id.clone());
        let mut processes = self
            .processes
            .lock()
            .map_err(|_| PtyProcessError::Unavailable)?;
        if processes.contains_key(&key) {
            return Err(PtyProcessError::Conflict(spec.process_id));
        }
        let process = PtyProcess::spawn(&spec, self.max_output_bytes)?;
        processes.insert(key, Arc::new(Mutex::new(process)));
        Ok(spec.process_id)
    }

    pub fn send(
        &self,
        run_id: &RunId,
        process_id: &PtyProcessId,
        input: &str,
    ) -> Result<(), PtyProcessError> {
        let process = self.process(run_id, process_id)?;
        let result = process
            .lock()
            .map_err(|_| PtyProcessError::Unavailable)?
            .send(input);
        result
    }

    pub fn status(
        &self,
        run_id: &RunId,
        process_id: &PtyProcessId,
    ) -> Result<Option<i32>, PtyProcessError> {
        let process = self.process(run_id, process_id)?;
        let mut process = process.lock().map_err(|_| PtyProcessError::Unavailable)?;
        let status = process.status()?;
        // ConPTY owns the pipe writer. Release it when the watcher observes
        // exit even if no incremental read is waiting for the final bytes.
        #[cfg(windows)]
        if status.is_some() {
            process.writer.take();
            process.master.take();
        }
        Ok(status)
    }

    pub(crate) fn transcript(
        &self,
        run_id: &RunId,
        process_id: &PtyProcessId,
    ) -> Result<PtyTranscript, PtyProcessError> {
        let process = self.process(run_id, process_id)?;
        let output = process
            .lock()
            .map_err(|_| PtyProcessError::Unavailable)?
            .output
            .clone();
        let eof = output
            .0
            .lock()
            .map_err(|_| PtyProcessError::Unavailable)?
            .eof
            .clone();
        Ok(PtyTranscript { output, eof })
    }

    pub(crate) fn output_tail(
        &self,
        run_id: &RunId,
        process_id: &PtyProcessId,
    ) -> Result<(u64, Vec<String>), PtyProcessError> {
        let process = self.process(run_id, process_id)?;
        let output = process
            .lock()
            .map_err(|_| PtyProcessError::Unavailable)?
            .output
            .clone();
        let buffer = output.0.lock().map_err(|_| PtyProcessError::Unavailable)?;
        Ok(buffer.tail_preview())
    }

    pub fn read(
        &self,
        run_id: &RunId,
        process_id: &PtyProcessId,
        timeout: Duration,
        settle: Duration,
        cancellation: &CancellationToken,
    ) -> Result<PtyReadResult, PtyProcessError> {
        self.read_with_options(
            run_id,
            process_id,
            PtyReadOptions {
                timeout,
                settle,
                yield_requested: CancellationToken::new(),
            },
            cancellation,
        )
    }

    /// Observe buffered output with an optional cooperative Host yield signal.
    /// Yielding returns the current buffer and leaves the PTY alive.
    pub fn read_with_options(
        &self,
        run_id: &RunId,
        process_id: &PtyProcessId,
        options: PtyReadOptions,
        cancellation: &CancellationToken,
    ) -> Result<PtyReadResult, PtyProcessError> {
        let PtyReadOptions {
            timeout,
            settle,
            yield_requested,
        } = options;
        if timeout.is_zero() || settle.is_zero() {
            return Err(PtyProcessError::Invalid(
                "PTY read timeout and settle duration must be positive".to_owned(),
            ));
        }
        let process = self.process(run_id, process_id)?;
        let output = process
            .lock()
            .map_err(|_| PtyProcessError::Unavailable)?
            .output
            .clone();
        let started = Instant::now();
        let mut last_change = Instant::now();
        let mut observed_generation = 0_u64;
        let (buffer, changed) = &*output;
        let mut buffer = buffer.lock().map_err(|_| PtyProcessError::Unavailable)?;
        let exit_code = loop {
            if cancellation.is_cancelled() {
                return Err(PtyProcessError::Cancelled);
            }
            if buffer.generation != observed_generation {
                observed_generation = buffer.generation;
                last_change = Instant::now();
            }
            if buffer.closed || cfg!(windows) {
                // PTY EOF can precede an observable child exit. Do not hold the
                // output lock while inspecting the process: termination takes
                // the process lock before closing its output buffer.
                drop(buffer);
                let status = {
                    let mut process = process.lock().map_err(|_| PtyProcessError::Unavailable)?;
                    let status = process.status()?;
                    // ConPTY owns the write end of the output pipe until the
                    // master closes. Keep the reader alive to collect its tail.
                    #[cfg(windows)]
                    if status.is_some() {
                        process.writer.take();
                        process.master.take();
                    }
                    status
                };
                buffer = output.0.lock().map_err(|_| PtyProcessError::Unavailable)?;
                if buffer.closed && status.is_some() {
                    break status;
                }
            }
            if (buffer.stream.readable(buffer.closed) && last_change.elapsed() >= settle)
                || yield_requested.is_cancelled()
                || started.elapsed() >= timeout
            {
                // Reporting an exit here would let the supervisor remove the
                // session before the reader delivered the last output bytes.
                break None;
            }
            let remaining = timeout.saturating_sub(started.elapsed());
            let wait = remaining.min(Duration::from_millis(50));
            let (next, _) = changed
                .wait_timeout(buffer, wait)
                .map_err(|_| PtyProcessError::Unavailable)?;
            buffer = next;
        };
        let (raw, dropped_bytes) = buffer.drain();
        drop(buffer);
        let output = strip_ansi_escapes::strip(&raw);
        Ok(PtyReadResult {
            output: String::from_utf8_lossy(&output).replace('\r', ""),
            dropped_bytes,
            alive: exit_code.is_none(),
            exit_code,
        })
    }

    pub fn close(&self, run_id: &RunId, process_id: &PtyProcessId) -> Result<(), PtyProcessError> {
        let process = self
            .processes
            .lock()
            .map_err(|_| PtyProcessError::Unavailable)?
            .remove(&(run_id.clone(), process_id.clone()))
            .ok_or_else(|| PtyProcessError::NotFound(process_id.clone()))?;
        process
            .lock()
            .map_err(|_| PtyProcessError::Unavailable)?
            .terminate();
        Ok(())
    }

    pub fn list(&self, run_id: &RunId) -> Result<Vec<PtyProcessId>, PtyProcessError> {
        let processes = self
            .processes
            .lock()
            .map_err(|_| PtyProcessError::Unavailable)?;
        Ok(processes
            .keys()
            .filter(|(owner, _)| owner == run_id)
            .map(|(_, process_id)| process_id.clone())
            .collect())
    }

    pub fn close_run(&self, run_id: &RunId) -> Result<usize, PtyProcessError> {
        let owned = {
            let mut processes = self
                .processes
                .lock()
                .map_err(|_| PtyProcessError::Unavailable)?;
            let keys = processes
                .keys()
                .filter(|(owner, _)| owner == run_id)
                .cloned()
                .collect::<Vec<_>>();
            keys.into_iter()
                .filter_map(|key| processes.remove(&key))
                .collect::<Vec<_>>()
        };
        let count = owned.len();
        for process in owned {
            if let Ok(mut process) = process.lock() {
                process.terminate();
            }
        }
        Ok(count)
    }

    pub fn gc(&self) -> Result<usize, PtyProcessError> {
        let expired = {
            let processes = self
                .processes
                .lock()
                .map_err(|_| PtyProcessError::Unavailable)?;
            processes
                .iter()
                .filter_map(|(key, process)| {
                    process
                        .lock()
                        .ok()
                        .filter(|process| process.last_activity.elapsed() > self.idle_timeout)
                        .map(|_| key.clone())
                })
                .collect::<Vec<_>>()
        };
        for (run_id, process_id) in &expired {
            let _ = self.close(run_id, process_id);
        }
        Ok(expired.len())
    }

    fn process(
        &self,
        run_id: &RunId,
        process_id: &PtyProcessId,
    ) -> Result<Arc<Mutex<PtyProcess>>, PtyProcessError> {
        self.processes
            .lock()
            .map_err(|_| PtyProcessError::Unavailable)?
            .get(&(run_id.clone(), process_id.clone()))
            .cloned()
            .ok_or_else(|| PtyProcessError::NotFound(process_id.clone()))
    }
}

impl Drop for PtyProcessManager {
    fn drop(&mut self) {
        if let Ok(mut processes) = self.processes.lock() {
            for (_, process) in processes.iter_mut() {
                if let Ok(mut process) = process.lock() {
                    process.terminate();
                }
            }
            processes.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_handles_are_run_scoped() {
        let manager = PtyProcessManager::new(1024, Duration::from_secs(60)).unwrap();
        let process_id = PtyProcessId::new("process-1").unwrap();
        assert!(matches!(
            manager.send(&RunId::new("another-run"), &process_id, "hello"),
            Err(PtyProcessError::NotFound(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn child_exit_does_not_discard_a_pending_terminal_read() {
        let manager = PtyProcessManager::new(1024, Duration::from_secs(60)).unwrap();
        let run_id = RunId::new("pending-output");
        let process_id = PtyProcessId::new("pending-terminal").unwrap();
        manager
            .create(PtySpawnSpec {
                run_id: run_id.clone(),
                process_id: process_id.clone(),
                program: std::fs::canonicalize("/bin/sh")
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                args: vec!["-c".into(), "printf 'ready'; exit 7".into()],
                cwd: std::fs::canonicalize(".").unwrap(),
                environment: BTreeMap::new(),
                rows: 24,
                cols: 80,
            })
            .unwrap();
        let process = manager.process(&run_id, &process_id).unwrap();
        // Hold back the last reader notification without racing the OS.
        let output = {
            let mut child = process.lock().unwrap();
            assert_eq!(child.child.wait().unwrap().exit_code(), 7);
            child.reader_thread.take().unwrap().join().unwrap();
            child.output.clone()
        };
        output.0.lock().unwrap().closed = false;
        let yield_requested = CancellationToken::new();
        yield_requested.cancel();
        let first = manager
            .read_with_options(
                &run_id,
                &process_id,
                PtyReadOptions {
                    timeout: Duration::from_secs(5),
                    settle: Duration::from_secs(5),
                    yield_requested,
                },
                &CancellationToken::new(),
            )
            .unwrap();
        assert_eq!(first.output, "ready");
        assert_eq!(first.exit_code, None);
        assert!(first.alive);
        {
            let mut buffer = output.0.lock().unwrap();
            buffer.push_bounded(b" trailing", 1024);
            buffer.closed = true;
            buffer.eof.cancel();
        }
        let last = manager
            .read(
                &run_id,
                &process_id,
                Duration::from_secs(1),
                Duration::from_secs(1),
                &CancellationToken::new(),
            )
            .unwrap();
        assert_eq!(last.output, " trailing");
        assert_eq!(last.exit_code, Some(7));
        assert!(!last.alive);
        manager.close(&run_id, &process_id).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn closed_output_keeps_waiting_for_the_child_until_the_observation_deadline() {
        let manager = PtyProcessManager::new(1024, Duration::from_secs(60)).unwrap();
        let run_id = RunId::new("closed-output-run");
        let process_id = PtyProcessId::new("closed-output-process").unwrap();
        manager
            .create(PtySpawnSpec {
                run_id: run_id.clone(),
                process_id: process_id.clone(),
                program: std::fs::canonicalize("/bin/sh")
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                args: vec!["-c".to_owned(), "read reply; exit 7".to_owned()],
                cwd: std::fs::canonicalize(".").unwrap(),
                environment: BTreeMap::from([("PATH".to_owned(), "/usr/bin:/bin".to_owned())]),
                rows: 24,
                cols: 80,
            })
            .unwrap();
        let process = manager.process(&run_id, &process_id).unwrap();
        let output = process.lock().unwrap().output.clone();
        // Drive the reader's EOF state independently of the real child. This
        // isolates the interval before exit status is visible, without relying
        // on the OS to schedule EOF and child reaping in a particular order.
        output.0.lock().unwrap().closed = true;
        assert_eq!(manager.status(&run_id, &process_id).unwrap(), None);

        let deadline = Duration::from_millis(200);
        let started = Instant::now();
        let pending = manager
            .read(
                &run_id,
                &process_id,
                deadline,
                deadline,
                &CancellationToken::new(),
            )
            .unwrap();
        assert!(started.elapsed() >= deadline, "EOF ended the wait early");
        assert!(pending.alive);
        assert_eq!(pending.exit_code, None);
        assert!(pending.output.is_empty());
        assert_eq!(manager.list(&run_id).unwrap(), vec![process_id.clone()]);

        manager.send(&run_id, &process_id, "finish\n").unwrap();
        let completed = manager
            .read(
                &run_id,
                &process_id,
                Duration::from_secs(5),
                Duration::from_secs(5),
                &CancellationToken::new(),
            )
            .unwrap();
        assert!(!completed.alive);
        assert_eq!(completed.exit_code, Some(7));
        manager.close(&run_id, &process_id).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn create_write_read_and_close_are_bounded_by_the_owning_run() {
        let manager = PtyProcessManager::new(4 * 1024, Duration::from_secs(60)).unwrap();
        let run_id = RunId::new("run-1");
        let process_id = PtyProcessId::new("process-1").unwrap();
        let program = std::fs::canonicalize("/bin/cat").unwrap();
        let cwd = std::fs::canonicalize(std::env::current_dir().unwrap()).unwrap();
        manager
            .create(PtySpawnSpec {
                run_id: run_id.clone(),
                process_id: process_id.clone(),
                program: program.to_string_lossy().to_string(),
                args: Vec::new(),
                cwd,
                environment: BTreeMap::new(),
                rows: 24,
                cols: 80,
            })
            .unwrap();

        assert!(matches!(
            manager.send(&RunId::new("run-2"), &process_id, "escape\n"),
            Err(PtyProcessError::NotFound(_))
        ));
        manager.send(&run_id, &process_id, "hello\n").unwrap();
        let read = manager
            .read(
                &run_id,
                &process_id,
                Duration::from_secs(2),
                Duration::from_millis(50),
                &CancellationToken::new(),
            )
            .unwrap();
        assert!(read.output.contains("hello"));
        assert_eq!(read.dropped_bytes, 0);
        assert!(read.alive);
        assert_eq!(manager.list(&run_id).unwrap(), vec![process_id.clone()]);
        manager.close(&run_id, &process_id).unwrap();
        assert!(manager.list(&run_id).unwrap().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn one_thousand_pty_read_cancellations_leave_no_read_handle_and_have_subsecond_p99() {
        const CANCELLATION_CASES: usize = 1_000;

        let manager = Arc::new(PtyProcessManager::new(4 * 1024, Duration::from_secs(60)).unwrap());
        let run_id = RunId::new("pty-read-cancel-run");
        let process_id = PtyProcessId::new("pty-read-cancel-process").unwrap();
        manager
            .create(PtySpawnSpec {
                run_id: run_id.clone(),
                process_id: process_id.clone(),
                program: std::fs::canonicalize("/bin/cat")
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                args: Vec::new(),
                cwd: std::fs::canonicalize(std::env::current_dir().unwrap()).unwrap(),
                environment: BTreeMap::new(),
                rows: 24,
                cols: 80,
            })
            .unwrap();

        const BATCH_SIZE: usize = 50;
        let mut latencies = Vec::with_capacity(CANCELLATION_CASES);
        for _ in 0..(CANCELLATION_CASES / BATCH_SIZE) {
            let cancellation = CancellationToken::new();
            let barrier = Arc::new(std::sync::Barrier::new(BATCH_SIZE + 1));
            let mut readers = Vec::with_capacity(BATCH_SIZE);
            for _ in 0..BATCH_SIZE {
                let manager = manager.clone();
                let run_id = run_id.clone();
                let process_id = process_id.clone();
                let cancellation = cancellation.clone();
                let barrier = barrier.clone();
                readers.push(std::thread::spawn(move || {
                    barrier.wait();
                    let result = manager.read(
                        &run_id,
                        &process_id,
                        Duration::from_secs(60),
                        Duration::from_secs(60),
                        &cancellation,
                    );
                    (result, std::time::Instant::now())
                }));
            }
            barrier.wait();
            let cancelled_at = std::time::Instant::now();
            cancellation.cancel();
            for reader in readers {
                let (result, finished_at) = reader.join().unwrap();
                assert!(matches!(result, Err(PtyProcessError::Cancelled)));
                latencies.push(finished_at.duration_since(cancelled_at));
            }
        }
        latencies.sort_unstable();
        let p99 = latencies[(CANCELLATION_CASES * 99 / 100).saturating_sub(1)];
        assert!(
            p99 <= Duration::from_secs(1),
            "PTY read cancel p99 was {p99:?}"
        );
        assert_eq!(manager.list(&run_id).unwrap(), vec![process_id.clone()]);
        manager.close(&run_id, &process_id).unwrap();
        assert!(manager.list(&run_id).unwrap().is_empty());
    }
}
