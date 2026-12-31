//! A session is a chain of immutable JSON arrays and one replaceable tail.
//! The original session-<id>.json is always the commit point. Its first
//! sequence determines the preceding segment's last sequence, recursively.
//! A legacy array needs no migration. A reader opens the tail first and never
//! follows a segment staged by a writer that has not published its new tail.

use super::*;
use std::io::{ErrorKind, Read};

const SEGMENT_BYTES: usize = 512 * 1024;
const SEGMENT_RECORDS: usize = 128;

fn corrupt(message: impl Into<String>) -> AgentSessionError {
    AgentSessionError::Corrupt(message.into())
}

fn segment_path(head: &Path, last: u64) -> PathBuf {
    head.with_extension(format!("{last:020}.json"))
}

// File identity and change time invalidate a warm segment on replacement,
// truncation or same-length edits (including edits restoring the mtime).
// On filesystems without a precise change time compare content instead.
#[cfg(unix)]
#[derive(PartialEq, Eq)]
struct ChangeToken(u64, u64, i64, i64, u64);

#[cfg(unix)]
fn change_token(meta: &fs::Metadata) -> Option<ChangeToken> {
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    // Avoid trusting a stamp still within the filesystem clock tick or
    // one from a filesystem reporting only whole milliseconds.
    let changed = UNIX_EPOCH.checked_add(Duration::new(
        meta.ctime().try_into().ok()?,
        meta.ctime_nsec().try_into().ok()?,
    ))?;
    (meta.ctime_nsec() % 1_000_000 != 0
        && SystemTime::now().duration_since(changed).ok()? > Duration::from_millis(20))
    .then(|| {
        ChangeToken(
            meta.dev(),
            meta.ino(),
            meta.ctime(),
            meta.ctime_nsec(),
            meta.len(),
        )
    })
}

struct Part {
    path: PathBuf,
    digest: Digest,
    len: usize,
    #[cfg(unix)]
    token: Option<ChangeToken>,
}

impl Part {
    fn new(path: PathBuf, bytes: &[u8]) -> Self {
        Self {
            path,
            digest: Digest::sha256(bytes),
            len: bytes.len(),
            #[cfg(unix)]
            token: None,
        }
    }

    fn unchanged(&mut self, sealed: bool) -> Result<bool, AgentSessionError> {
        let meta = fs::symlink_metadata(&self.path).map_err(session_unavailable)?;
        if !meta.is_file() || meta.len() != self.len as u64 {
            return Ok(false);
        }
        #[cfg(unix)]
        if sealed && self.token.is_some() && self.token == change_token(&meta) {
            return Ok(true);
        }
        #[cfg(not(unix))]
        let _ = sealed;
        // Always compare the current tail, and any sealed file whose change
        // token has moved (including a changed link count during rotation).
        if self.digest != Digest::sha256(fs::read(&self.path).map_err(session_unavailable)?) {
            return Ok(false);
        }
        #[cfg(unix)]
        {
            self.token = change_token(&meta);
        }
        Ok(true)
    }
}

fn read_part(path: PathBuf) -> Result<(Part, Vec<AgentSessionRecord>), AgentSessionError> {
    if !fs::symlink_metadata(&path)
        .map_err(session_unavailable)?
        .is_file()
    {
        return Err(corrupt("expected a regular session file"));
    }
    let mut file = File::open(&path).map_err(session_unavailable)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(session_unavailable)?;
    let records = serde_json::from_slice(&bytes)
        .map_err(|error| corrupt(format!("could not decode {}: {error}", path.display())))?;
    Ok((Part::new(path, &bytes), records))
}

fn sync_directory(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    File::open(path.parent().expect("journal file has a parent"))?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

// Never modify a published inode. Both readers holding an old handle and
// readers following a newly published tail see a complete snapshot.
fn publish(path: &Path, bytes: &[u8]) -> Result<Part, AgentSessionError> {
    let tmp = path.with_file_name(format!(".session-journal-{}.tmp", uuid::Uuid::new_v4()));
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&tmp)
        .map_err(session_unavailable)?;
    let result = (|| {
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&tmp, path)?;
        sync_directory(path)
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(&tmp);
        return Err(session_unavailable(error));
    }
    Ok(Part::new(path.to_owned(), bytes))
}

fn freeze(tail: &Part, last: u64) -> Result<Part, AgentSessionError> {
    let path = segment_path(&tail.path, last);
    match fs::hard_link(&tail.path, &path) {
        Ok(()) => {}
        Err(_) if path.try_exists().map_err(session_unavailable)? => {
            // A crash after staging the segment leaves the previous tail
            // authoritative. Accept only the exact bytes of that tail.
            if !fs::symlink_metadata(&path)
                .map_err(session_unavailable)?
                .is_file()
                || Digest::sha256(fs::read(&path).map_err(session_unavailable)?) != tail.digest
            {
                return Err(corrupt("conflicting staged session segment"));
            }
        }
        Err(_) => {
            // Some volumes do not support hard links.
            if !matches!(fs::symlink_metadata(&path),Err(e) if e.kind()==ErrorKind::NotFound) {
                return Err(corrupt("cannot create session segment at occupied path"));
            }
            let bytes = fs::read(&tail.path).map_err(session_unavailable)?;
            if Digest::sha256(&bytes) != tail.digest {
                return Err(corrupt("session changed during rollover"));
            }
            return publish(&path, &bytes);
        }
    }
    sync_directory(&path).map_err(session_unavailable)?;
    Ok(Part {
        path,
        digest: tail.digest.clone(),
        len: tail.len,
        #[cfg(unix)]
        token: None,
    })
}

/// Cache one checked session per store. A directory browse does not retain a
/// trace per conversation. Loads and appends share this validation boundary.
pub(super) struct Snapshot {
    head: PathBuf,
    parts: Vec<Part>,
    tail_start: usize,
    trace: ValidatedSessionTrace,
}

impl Snapshot {
    fn read(head: PathBuf, id: &AgentSessionId) -> Result<Self, AgentSessionError> {
        if matches!(fs::symlink_metadata(&head), Err(error) if error.kind() == ErrorKind::NotFound)
        {
            let prefix = format!("{}.", head.file_stem().unwrap().to_string_lossy());
            match fs::read_dir(head.parent().unwrap()) {
                Ok(entries) => {
                    for entry in entries {
                        let name = entry.map_err(session_unavailable)?.file_name();
                        let name = name.to_string_lossy();
                        if name
                            .strip_prefix(&prefix)
                            .and_then(|n| n.strip_suffix(".json"))
                            .is_some_and(|n| n.len() == 20 && n.bytes().all(|b| b.is_ascii_digit()))
                            && !head.try_exists().map_err(session_unavailable)?
                        {
                            return Err(corrupt("session tail missing from segmented journal"));
                        }
                    }
                }
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(session_unavailable(error)),
            }
            return Ok(Self {
                head,
                parts: Vec::new(),
                tail_start: 0,
                trace: ValidatedSessionTrace::new(id, Vec::new())?,
            });
        }
        let (tail, records) = read_part(head.clone())?;
        let tail_count = records.len();
        if tail_count == 0 {
            return Err(corrupt("empty session tail"));
        }
        let mut parts = vec![tail];
        let mut chunks = vec![records];
        while let Some(first) = chunks.last().and_then(|chunk| chunk.first()) {
            if first.session_seq <= 1 {
                break;
            }
            let last = first.session_seq - 1;
            let path = segment_path(&head, last);
            if !path.try_exists().map_err(session_unavailable)? {
                return Err(corrupt(format!("missing session segment ending at {last}")));
            }
            let (part, records) = read_part(path)?;
            if records.last().map(|r| r.session_seq) != Some(last)
                || records.first().is_none_or(|r| r.session_seq > last)
            {
                return Err(corrupt("session segment sequence mismatch"));
            }
            parts.push(part);
            chunks.push(records);
        }
        parts.reverse();
        let records: Vec<_> = chunks.into_iter().rev().flatten().collect();
        Ok(Self {
            head,
            parts,
            tail_start: records.len() - tail_count,
            trace: ValidatedSessionTrace::new(id, records)?,
        })
    }

    fn unchanged(&mut self) -> Result<bool, AgentSessionError> {
        if self.parts.is_empty() {
            return Ok(false);
        }
        for part in &mut self.parts {
            if !part.unchanged(part.path != self.head)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn append(
        &mut self,
        draft: AgentSessionEventDraft,
    ) -> Result<AgentSessionAppend, AgentSessionError> {
        self.trace.append_with(draft, |prefix, record| {
            let rollover = self.parts.last().filter(|tail| {
                tail.len >= SEGMENT_BYTES || prefix.len() - self.tail_start >= SEGMENT_RECORDS
            });
            let start = if rollover.is_some() {
                prefix.len()
            } else {
                self.tail_start
            };
            let records: Vec<_> = prefix[start..].iter().chain([record]).collect();
            let bytes = serde_json::to_vec(&records)
                .map_err(|e| corrupt(format!("could not encode session tail: {e}")))?;

            // Keep the old segment paths and prefix until the replacement is
            // durable. A failed publication can leave a staged segment on disk.
            let sealed = rollover
                .map(|tail| freeze(tail, prefix.len() as u64))
                .transpose()?;
            let tail = publish(&self.head, &bytes)?;
            self.parts.pop();
            if let Some(part) = sealed {
                self.parts.push(part);
            }
            self.parts.push(tail);
            self.tail_start = start;
            Ok(())
        })
    }
}

impl FileAgentJournalStore {
    fn with_session<T>(
        &self,
        id: &AgentSessionId,
        op: impl FnOnce(&mut Snapshot) -> Result<T, AgentSessionError>,
    ) -> Result<T, AgentSessionError> {
        let head = self.session_path(id);
        let mut cache = self
            .session_cache
            .lock()
            .map_err(|_| session_unavailable("session cache poisoned"))?;
        // Keep the previous witness on read or validation failure. In
        // particular a retry must not accept a truncated but valid prefix.
        match cache.as_mut() {
            Some(old) if old.head == head => {
                if !old.unchanged()? {
                    let fresh = Snapshot::read(head, id)?;
                    if !fresh.trace.records().starts_with(old.trace.records()) {
                        return Err(corrupt("session changed its committed prefix"));
                    }
                    // A rename may have succeeded before directory sync failed.
                    // Finish that barrier before acknowledging a visible retry.
                    if fresh.trace.records().len() > old.trace.records().len() {
                        sync_directory(&fresh.head).map_err(session_unavailable)?;
                    }
                    *old = fresh;
                }
            }
            _ => *cache = Some(Snapshot::read(head, id)?),
        }
        op(cache.as_mut().expect("session was loaded"))
    }

    pub(super) fn load_session_sync(
        &self,
        id: &AgentSessionId,
    ) -> Result<ValidatedSessionTrace, AgentSessionError> {
        if self.read_only {
            return Ok(Snapshot::read(self.session_path(id), id)?.trace);
        }
        self.with_session(id, |s| Ok(s.trace.clone()))
    }

    pub(super) fn append_session_sync(
        &self,
        draft: AgentSessionEventDraft,
    ) -> Result<AgentSessionAppend, AgentSessionError> {
        self.require_writer().map_err(session_unavailable)?;
        self.with_session(&draft.session_id.clone(), |s| s.append(draft))
    }
}
