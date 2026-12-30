//! Crash-safe, single-writer filesystem implementation of Host Agent,
//! Agent Session, Tool Effect, and Generic Agent private checkpoint journals.
//!
//! Each Agent Run is one validated snapshot file. This store serializes updates
//! to the same file and commits through a same-directory temporary file,
//! file sync, atomic rename, and directory sync. Deployments requiring
//! concurrent writers across processes should use a database-backed plugin.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use fs2::FileExt;
use orchestral_core::agent_protocol::{
    spi::{
        AgentJournalStore, AgentJournalStoreError, AgentRunCatalogEntry, AppendAgentRecordOutcome,
        CreateAgentRunOutcome, StoredAgentRun,
    },
    wire::{AgentEvent, AgentJournalRecord, AgentSessionId, Digest, PendingRequestPayload, RunId},
};
use orchestral_core::agent_session::{
    AgentSessionAppend, AgentSessionError, AgentSessionEventDraft, AgentSessionJournalStore,
    AgentSessionRecord, ValidatedSessionTrace,
};
use orchestral_core::tool_effect::{
    replay_tool_effect, PreparedToolEffect, ToolAuthorizationEvidence, ToolEffectAppend,
    ToolEffectAttemptId, ToolEffectError, ToolEffectEvent, ToolEffectEventDraft, ToolEffectEventId,
    ToolEffectJournalRecord, ToolEffectJournalStore, ToolEffectKey, ToolObservationStatus,
    ToolPolicyStart,
};
use orchestral_core::tool_protocol::ToolOutcome;
use orchestral_runtime::generic_agent_checkpoint::GenericCheckpointValidationCache;
use orchestral_runtime::{
    AppendGenericCheckpointOutcome, CreateGenericRunOutcome, GenericAgentCheckpointStore,
    GenericAgentRunRegistration, GenericCheckpointDraft, GenericCheckpointError,
    GenericCheckpointRecord, StoredGenericAgentRun,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

const AGENT_RUN_FILE_SCHEMA_VERSION: u32 = 1;
const EFFECT_WRITER_STRIPES: usize = 64;
const MAX_CACHED_CHECKPOINT_BYTES: usize = 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedAgentRun {
    schema_version: u32,
    run: StoredAgentRun,
}

#[derive(Clone)]
pub struct FileAgentJournalStore {
    root: Arc<PathBuf>,
    writer_gate: Arc<Mutex<()>>,
    effect_writer_gates: Arc<[Mutex<()>; EFFECT_WRITER_STRIPES]>,
    checkpoint_validation: Arc<Mutex<GenericCheckpointValidationCache>>,
    read_only: bool,
    writer_lease: Option<Arc<File>>,
    // Only the process holding the exclusive lease sees every atomic rename.
    // Other access modes must rediscover changes from disk on each call.
    catalog: Arc<Mutex<Option<Vec<AgentRunCatalogEntry>>>>,
}

impl FileAgentJournalStore {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, AgentJournalStoreError> {
        Self::open_with_access(root, JournalAccess::UncoordinatedWriter)
    }

    /// Opens a filesystem journal as its sole cooperating writer.
    ///
    /// The lease lives for the lifetime of this store and prevents a second
    /// Host or control CLI from rehydrating and mutating the same Run journal.
    /// Read-only discovery clients may still open the directory concurrently.
    pub fn open_single_writer(root: impl Into<PathBuf>) -> Result<Self, AgentJournalStoreError> {
        Self::open_with_access(root, JournalAccess::SingleWriter)
    }

    /// Opens a journal for discovery without creating the directory or mutating
    /// any trace. A missing journal reads as empty until a writer creates it.
    pub fn open_read_only(root: impl Into<PathBuf>) -> Result<Self, AgentJournalStoreError> {
        Self::open_with_access(root, JournalAccess::ReadOnly)
    }

    fn open_with_access(
        root: impl Into<PathBuf>,
        access: JournalAccess,
    ) -> Result<Self, AgentJournalStoreError> {
        let root = root.into();
        if access != JournalAccess::ReadOnly {
            fs::create_dir_all(&root).map_err(unavailable)?;
        }
        match fs::metadata(&root) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => {
                return Err(AgentJournalStoreError::Unavailable(format!(
                    "Agent journal root is not a directory: {}",
                    root.display()
                )));
            }
            Err(error)
                if access == JournalAccess::ReadOnly
                    && error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(unavailable(error)),
        }
        let writer_lease = if access == JournalAccess::SingleWriter {
            let path = root.join(".writer.lock");
            let lease = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&path)
                .map_err(unavailable)?;
            lease.try_lock_exclusive().map_err(|error| {
                AgentJournalStoreError::Unavailable(format!(
                    "Agent journal already has an active control writer at {}: {error}",
                    root.display()
                ))
            })?;
            Some(Arc::new(lease))
        } else {
            None
        };
        Ok(Self {
            root: Arc::new(root),
            writer_gate: Arc::new(Mutex::new(())),
            effect_writer_gates: Arc::new(std::array::from_fn(|_| Mutex::new(()))),
            checkpoint_validation: Arc::default(),
            read_only: access == JournalAccess::ReadOnly,
            writer_lease,
            catalog: Arc::default(),
        })
    }

    pub fn root(&self) -> &Path {
        self.root.as_path()
    }

    fn require_writer(&self) -> Result<(), String> {
        if self.read_only {
            Err(format!(
                "Agent journal is open read-only: {}",
                self.root.display()
            ))
        } else {
            Ok(())
        }
    }

    fn run_path(&self, run_id: &RunId) -> PathBuf {
        let digest = Digest::sha256(run_id.as_str());
        self.root.join(format!("run-{}.json", digest.as_str()))
    }

    fn session_path(&self, session_id: &AgentSessionId) -> PathBuf {
        let digest = Digest::sha256(session_id.as_str());
        self.root.join(format!("session-{}.json", digest.as_str()))
    }

    fn effect_path(&self, key: &ToolEffectKey) -> PathBuf {
        let digest = Digest::sha256(format!("{}\0{}", key.run_id.as_str(), key.call_id.as_str()));
        self.root.join(format!("effect-{}.json", digest.as_str()))
    }

    fn effect_writer_gate(&self, key: &ToolEffectKey) -> &Mutex<()> {
        use std::hash::{DefaultHasher, Hash, Hasher};

        // All clones must serialize a destination from load through directory sync.
        // A fixed number of locks bounds memory. Collisions just serialize extra writes.
        let mut hasher = DefaultHasher::new();
        self.effect_path(key).hash(&mut hasher);
        &self.effect_writer_gates[hasher.finish() as usize % EFFECT_WRITER_STRIPES]
    }

    fn lock_effect(
        &self,
        key: &ToolEffectKey,
    ) -> Result<std::sync::MutexGuard<'_, ()>, ToolEffectError> {
        self.effect_writer_gate(key)
            .lock()
            .map_err(|_| ToolEffectError::StoreUnavailable("writer lock poisoned".to_owned()))
    }

    fn generic_checkpoint_path(&self, run_id: &RunId) -> PathBuf {
        let digest = Digest::sha256(run_id.as_str());
        self.root
            .join(format!("generic-checkpoint-{}.json", digest.as_str()))
    }

    fn load_sync(&self, run_id: &RunId) -> Result<Option<StoredAgentRun>, AgentJournalStoreError> {
        let path = self.run_path(run_id);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(unavailable(error)),
        };
        let run = decode_agent_run(&bytes, &path)?;
        if run.registration.run_id() != run_id {
            return Err(AgentJournalStoreError::InvalidData(format!(
                "journal filename identity does not match stored run_id: {}",
                path.display()
            )));
        }
        Ok(Some(run))
    }

    fn catalog_runs_sync(&self) -> Result<Vec<AgentRunCatalogEntry>, AgentJournalStoreError> {
        if self.writer_lease.is_none() {
            return self.scan_runs();
        }
        let mut catalog = self
            .catalog
            .lock()
            .map_err(|_| AgentJournalStoreError::Unavailable("Run catalog lock poisoned".into()))?;
        if let Some(entries) = catalog.as_ref() {
            return Ok(entries.clone());
        }
        let entries = self.scan_runs()?;
        *catalog = Some(entries.clone());
        Ok(entries)
    }

    fn scan_runs(&self) -> Result<Vec<AgentRunCatalogEntry>, AgentJournalStoreError> {
        let directory = match fs::read_dir(self.root.as_path()) {
            Ok(directory) => directory,
            Err(error) if self.read_only && error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Vec::new())
            }
            Err(error) => return Err(unavailable(error)),
        };
        let mut entries = Vec::new();
        for directory_entry in directory {
            let directory_entry = directory_entry.map_err(unavailable)?;
            let file_name = directory_entry.file_name();
            let Some(file_name) = file_name.to_str() else {
                continue;
            };
            if !file_name.starts_with("run-") || !file_name.ends_with(".json") {
                continue;
            }

            let path = directory_entry.path();
            let bytes = fs::read(&path).map_err(unavailable)?;
            let run = decode_agent_run(&bytes, &path)?;
            let metadata = directory_entry.metadata().map_err(unavailable)?;
            entries.push(Self::catalog_entry(&run, &metadata));
        }
        entries.sort_by(|left, right| left.run_id.cmp(&right.run_id));
        Ok(entries)
    }

    fn catalog_entry(run: &StoredAgentRun, metadata: &fs::Metadata) -> AgentRunCatalogEntry {
        let updated_at_unix_ms = metadata
            .modified()
            .ok()
            .and_then(system_time_unix_ms)
            .unwrap_or_default();
        let created_at_unix_ms = metadata
            .created()
            .ok()
            .and_then(system_time_unix_ms)
            .unwrap_or(updated_at_unix_ms);
        AgentRunCatalogEntry {
            run_id: run.registration.run_id().clone(),
            session_id: run.registration.request.run.spec.session_id.clone(),
            created_at_unix_ms,
            updated_at_unix_ms,
        }
    }

    fn write_sync(&self, run: &StoredAgentRun) -> Result<(), AgentJournalStoreError> {
        run.validate_shape()?;
        let destination = self.run_path(run.registration.run_id());
        let temporary = self.root.join(format!(
            ".journal-{}-{}.tmp",
            Digest::sha256(run.registration.run_id().as_str()).as_str(),
            uuid::Uuid::new_v4()
        ));
        let bytes = serde_json::to_vec(&PersistedAgentRun {
            schema_version: AGENT_RUN_FILE_SCHEMA_VERSION,
            run: run.clone(),
        })
        .map_err(|error| {
            AgentJournalStoreError::InvalidData(format!("could not encode Agent journal: {error}"))
        })?;
        let write_result = (|| {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            // Serialize publication with the first scan. Invalidate on any
            // post-rename error, including a failed directory sync.
            let mut catalog = self
                .catalog
                .lock()
                .map_err(|_| std::io::Error::other("Run catalog lock poisoned"))?;
            fs::rename(&temporary, &destination)?;
            let previous = catalog.take();
            #[cfg(unix)]
            File::open(self.root.as_path())?.sync_all()?;
            if let Some(mut entries) = previous {
                if let Ok(metadata) = file.metadata() {
                    let entry = Self::catalog_entry(run, &metadata);
                    match entries.binary_search_by(|item| item.run_id.cmp(&entry.run_id)) {
                        Ok(index) => entries[index] = entry,
                        Err(index) => entries.insert(index, entry),
                    }
                    *catalog = Some(entries);
                }
            }
            Ok::<(), std::io::Error>(())
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_file(&temporary);
            return Err(unavailable(error));
        }
        Ok(())
    }

    fn load_session_sync(
        &self,
        session_id: &AgentSessionId,
    ) -> Result<ValidatedSessionTrace, AgentSessionError> {
        let path = self.session_path(session_id);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return ValidatedSessionTrace::new(session_id, Vec::new())
            }
            Err(error) => return Err(session_unavailable(error)),
        };
        let records =
            serde_json::from_slice::<Vec<AgentSessionRecord>>(&bytes).map_err(|error| {
                AgentSessionError::Corrupt(format!("could not decode {}: {error}", path.display()))
            })?;
        ValidatedSessionTrace::new(session_id, records)
    }

    fn persist_validated_session_sync(
        &self,
        session_id: &AgentSessionId,
        records: &[AgentSessionRecord],
    ) -> Result<(), AgentSessionError> {
        let destination = self.session_path(session_id);
        let temporary = self.root.join(format!(
            ".session-journal-{}-{}.tmp",
            Digest::sha256(session_id.as_str()).as_str(),
            uuid::Uuid::new_v4()
        ));
        let bytes = serde_json::to_vec(records).map_err(|error| {
            AgentSessionError::Corrupt(format!("could not encode Agent Session journal: {error}"))
        })?;
        let write_result = (|| {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(&temporary, &destination)?;
            #[cfg(unix)]
            File::open(self.root.as_path())?.sync_all()?;
            Ok::<(), std::io::Error>(())
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_file(&temporary);
            return Err(session_unavailable(error));
        }
        Ok(())
    }

    // Decoding alone is not a read barrier. Replay before returning any
    // records, or replay the entire extended trace in write_effect_sync.
    fn decode_effect_sync(
        &self,
        key: &ToolEffectKey,
    ) -> Result<Vec<ToolEffectJournalRecord>, ToolEffectError> {
        let path = self.effect_path(key);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(effect_unavailable(error)),
        };
        serde_json::from_slice(&bytes).map_err(|error| {
            ToolEffectError::Corrupt(format!("could not decode {}: {error}", path.display()))
        })
    }

    fn write_effect_sync(
        &self,
        key: &ToolEffectKey,
        records: &[ToolEffectJournalRecord],
    ) -> Result<(), ToolEffectError> {
        replay_tool_effect(key, records)?;
        let destination = self.effect_path(key);
        let temporary = self.root.join(format!(
            ".effect-journal-{}-{}.tmp",
            Digest::sha256(format!("{}\0{}", key.run_id.as_str(), key.call_id.as_str())).as_str(),
            uuid::Uuid::new_v4()
        ));
        let bytes = serde_json::to_vec(records).map_err(|error| {
            ToolEffectError::Corrupt(format!("could not encode Tool effect journal: {error}"))
        })?;
        let write_result = (|| {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(&temporary, &destination)?;
            #[cfg(unix)]
            File::open(self.root.as_path())?.sync_all()?;
            Ok::<(), std::io::Error>(())
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_file(&temporary);
            return Err(effect_unavailable(error));
        }
        Ok(())
    }

    fn load_generic_checkpoint_sync(
        &self,
        run_id: &RunId,
    ) -> Result<Option<StoredGenericAgentRun>, GenericCheckpointError> {
        let run = self.decode_generic_checkpoint_sync(run_id)?;
        if let Some(run) = &run {
            run.validate()?;
        }
        Ok(run)
    }

    // Append validates the decoded prefix together with its new record
    // before publication. Other readers must use load_generic_checkpoint_sync.
    fn decode_generic_checkpoint_sync(
        &self,
        run_id: &RunId,
    ) -> Result<Option<StoredGenericAgentRun>, GenericCheckpointError> {
        let path = self.generic_checkpoint_path(run_id);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(checkpoint_unavailable(error)),
        };
        let run = serde_json::from_slice::<StoredGenericAgentRun>(&bytes).map_err(|error| {
            GenericCheckpointError::InvalidData(format!(
                "could not decode {}: {error}",
                path.display()
            ))
        })?;
        if run.registration.run_id() != run_id {
            return Err(GenericCheckpointError::InvalidData(format!(
                "Generic checkpoint filename identity does not match stored run_id: {}",
                path.display()
            )));
        }
        Ok(Some(run))
    }

    fn write_generic_checkpoint_sync(
        &self,
        run: &StoredGenericAgentRun,
    ) -> Result<(), GenericCheckpointError> {
        let run_id = run.registration.run_id();
        let destination = self.generic_checkpoint_path(run_id);
        let temporary = self.root.join(format!(
            ".generic-checkpoint-{}-{}.tmp",
            Digest::sha256(run_id.as_str()).as_str(),
            uuid::Uuid::new_v4()
        ));
        let bytes = serde_json::to_vec(run).map_err(|error| {
            GenericCheckpointError::InvalidData(format!(
                "could not encode Generic Agent checkpoint: {error}"
            ))
        })?;
        {
            // The writer always reads the actual file. Only a matching prefix
            // can reuse record checks. Reads and recovery still verify from zero.
            let mut cache = self
                .checkpoint_validation
                .lock()
                .map_err(|_| checkpoint_unavailable("checkpoint validation lock poisoned"))?;
            if bytes.len() > MAX_CACHED_CHECKPOINT_BYTES {
                *cache = GenericCheckpointValidationCache::default();
                run.validate()?;
            } else if matches!(
                cache.validate(run)?.phase,
                orchestral_runtime::GenericCheckpointPhase::Terminal
            ) {
                *cache = GenericCheckpointValidationCache::default();
            }
        }
        let write_result = (|| {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(&temporary, &destination)?;
            #[cfg(unix)]
            File::open(self.root.as_path())?.sync_all()?;
            Ok::<(), std::io::Error>(())
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_file(&temporary);
            return Err(checkpoint_unavailable(error));
        }
        Ok(())
    }

    async fn blocking<T, F>(&self, operation: F) -> Result<T, AgentJournalStoreError>
    where
        T: Send + 'static,
        F: FnOnce(Self) -> Result<T, AgentJournalStoreError> + Send + 'static,
    {
        let store = self.clone();
        tokio::task::spawn_blocking(move || operation(store))
            .await
            .map_err(|error| {
                AgentJournalStoreError::Unavailable(format!("Agent journal worker failed: {error}"))
            })?
    }

    async fn session_blocking<T, F>(&self, operation: F) -> Result<T, AgentSessionError>
    where
        T: Send + 'static,
        F: FnOnce(Self) -> Result<T, AgentSessionError> + Send + 'static,
    {
        let store = self.clone();
        tokio::task::spawn_blocking(move || operation(store))
            .await
            .map_err(|error| {
                AgentSessionError::StoreUnavailable(format!(
                    "Agent Session journal worker failed: {error}"
                ))
            })?
    }

    async fn effect_blocking<T, F>(&self, operation: F) -> Result<T, ToolEffectError>
    where
        T: Send + 'static,
        F: FnOnce(Self) -> Result<T, ToolEffectError> + Send + 'static,
    {
        let store = self.clone();
        tokio::task::spawn_blocking(move || operation(store))
            .await
            .map_err(|error| {
                ToolEffectError::StoreUnavailable(format!(
                    "Tool effect journal worker failed: {error}"
                ))
            })?
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JournalAccess {
    UncoordinatedWriter,
    SingleWriter,
    ReadOnly,
}

#[async_trait]
impl AgentJournalStore for FileAgentJournalStore {
    async fn load_run(
        &self,
        run_id: &RunId,
    ) -> Result<Option<StoredAgentRun>, AgentJournalStoreError> {
        let run_id = run_id.clone();
        self.blocking(move |store| store.load_sync(&run_id)).await
    }

    async fn create_run(
        &self,
        run: StoredAgentRun,
    ) -> Result<CreateAgentRunOutcome, AgentJournalStoreError> {
        self.blocking(move |store| {
            store
                .require_writer()
                .map_err(AgentJournalStoreError::Unavailable)?;
            let _guard = store
                .writer_gate
                .lock()
                .map_err(|_| AgentJournalStoreError::Unavailable("writer lock poisoned".into()))?;
            let run_id = run.registration.run_id().clone();
            if let Some(existing) = store.load_sync(&run_id)? {
                return if existing == run {
                    Ok(CreateAgentRunOutcome::ExactExisting)
                } else {
                    Err(AgentJournalStoreError::RunConflict(run_id))
                };
            }
            store.write_sync(&run)?;
            Ok(CreateAgentRunOutcome::Created)
        })
        .await
    }

    async fn append_record(
        &self,
        run_id: &RunId,
        expected_previous: u64,
        record: AgentJournalRecord,
    ) -> Result<AppendAgentRecordOutcome, AgentJournalStoreError> {
        let run_id = run_id.clone();
        self.blocking(move |store| {
            store
                .require_writer()
                .map_err(AgentJournalStoreError::Unavailable)?;
            let _guard = store
                .writer_gate
                .lock()
                .map_err(|_| AgentJournalStoreError::Unavailable("writer lock poisoned".into()))?;
            record
                .validate_integrity()
                .map_err(|error| AgentJournalStoreError::InvalidData(error.to_string()))?;
            if record.event.run_id != run_id {
                return Err(AgentJournalStoreError::InvalidData(
                    "record crossed an Agent Run boundary".to_owned(),
                ));
            }
            let mut run = store
                .load_sync(&run_id)?
                .ok_or_else(|| AgentJournalStoreError::RunNotFound(run_id.clone()))?;
            if let Some(existing) = run
                .records
                .iter()
                .find(|existing| existing.event.run_seq == record.event.run_seq)
            {
                return if existing == &record {
                    Ok(AppendAgentRecordOutcome::ExactDuplicate)
                } else {
                    Err(sequence_conflict(
                        &run_id,
                        expected_previous,
                        run.last_run_seq(),
                        record.event.run_seq,
                    ))
                };
            }
            let actual_previous = run.last_run_seq();
            if actual_previous != expected_previous || record.event.run_seq != expected_previous + 1
            {
                return Err(sequence_conflict(
                    &run_id,
                    expected_previous,
                    actual_previous,
                    record.event.run_seq,
                ));
            }
            run.records.push(record);
            store.write_sync(&run)?;
            Ok(AppendAgentRecordOutcome::Appended)
        })
        .await
    }

    async fn records(
        &self,
        run_id: &RunId,
        after_run_seq: u64,
    ) -> Result<Vec<AgentJournalRecord>, AgentJournalStoreError> {
        let run_id = run_id.clone();
        self.blocking(move |store| {
            let run = store
                .load_sync(&run_id)?
                .ok_or_else(|| AgentJournalStoreError::RunNotFound(run_id.clone()))?;
            Ok(run
                .records
                .into_iter()
                .filter(|record| record.event.run_seq > after_run_seq)
                .collect())
        })
        .await
    }

    async fn catalog_runs(&self) -> Result<Vec<AgentRunCatalogEntry>, AgentJournalStoreError> {
        self.blocking(|store| store.catalog_runs_sync()).await
    }
}

fn decode_agent_run(bytes: &[u8], path: &Path) -> Result<StoredAgentRun, AgentJournalStoreError> {
    let value = serde_json::from_slice::<Value>(bytes)
        .map_err(|error| invalid_journal(path, format!("could not decode JSON: {error}")))?;
    if value.get("schema_version").is_some() {
        let persisted = serde_json::from_value::<PersistedAgentRun>(value).map_err(|error| {
            invalid_journal(
                path,
                format!("could not decode versioned Agent Run: {error}"),
            )
        })?;
        if persisted.schema_version != AGENT_RUN_FILE_SCHEMA_VERSION {
            return Err(invalid_journal(
                path,
                format!(
                    "unsupported Agent Run file schema version {}",
                    persisted.schema_version
                ),
            ));
        }
        persisted
            .run
            .validate_shape()
            .map_err(|error| invalid_journal(path, error))?;
        return Ok(persisted.run);
    }

    decode_legacy_agent_run(value, path)
}

/// Decodes the unversioned file format used before the filesystem journal
/// gained an explicit schema envelope. The only accepted semantic migration
/// is the addition of an absent `session_approval_scope` field. Both legacy
/// digests are verified against the original JSON before the record is
/// resealed in memory under the current schema.
fn decode_legacy_agent_run(
    value: Value,
    path: &Path,
) -> Result<StoredAgentRun, AgentJournalStoreError> {
    let raw_records = value
        .get("records")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| invalid_journal(path, "legacy Agent Run has no records array"))?;
    let mut run = serde_json::from_value::<StoredAgentRun>(value).map_err(|error| {
        invalid_journal(path, format!("could not decode legacy Agent Run: {error}"))
    })?;
    if raw_records.len() != run.records.len() {
        return Err(invalid_journal(
            path,
            "legacy Agent Run record count changed during decoding",
        ));
    }

    for (raw, record) in raw_records.iter().zip(&mut run.records) {
        if record.validate_integrity().is_ok() {
            continue;
        }
        if !is_legacy_approval_without_session_scope(raw, record) {
            return Err(invalid_journal(
                path,
                format!(
                    "record {} does not match a supported legacy schema",
                    record.event.run_seq
                ),
            ));
        }
        verify_legacy_record_digests(raw, record, path)?;
        record.event.event_digest = record
            .event
            .computed_digest()
            .map_err(|error| invalid_journal(path, error))?;
        record.draft_digest = record
            .event
            .computed_draft_digest()
            .map_err(|error| invalid_journal(path, error))?;
        record
            .validate_integrity()
            .map_err(|error| invalid_journal(path, error))?;
    }
    run.validate_shape()
        .map_err(|error| invalid_journal(path, error))?;
    Ok(run)
}

fn is_legacy_approval_without_session_scope(raw: &Value, record: &AgentJournalRecord) -> bool {
    let AgentEvent::RequestOpened { request } = &record.event.payload else {
        return false;
    };
    let PendingRequestPayload::Approval {
        session_approval_scope,
        ..
    } = &request.payload
    else {
        return false;
    };
    if session_approval_scope.is_some() {
        return false;
    }
    let Some(payload) = raw
        .pointer("/event/payload/request/payload")
        .and_then(Value::as_object)
    else {
        return false;
    };
    payload.get("type").and_then(Value::as_str) == Some("approval")
        && !payload.contains_key("session_approval_scope")
}

fn verify_legacy_record_digests(
    raw: &Value,
    record: &AgentJournalRecord,
    path: &Path,
) -> Result<(), AgentJournalStoreError> {
    let mut event_view = raw
        .get("event")
        .cloned()
        .ok_or_else(|| invalid_journal(path, "legacy record has no event"))?;
    let event_fields = event_view
        .as_object_mut()
        .ok_or_else(|| invalid_journal(path, "legacy event is not an object"))?;
    event_fields
        .remove("event_digest")
        .ok_or_else(|| invalid_journal(path, "legacy event has no event_digest"))?;
    if digest_json(&event_view, path)? != record.event.event_digest {
        return Err(invalid_journal(
            path,
            format!(
                "legacy event digest mismatch at run_seq {}",
                record.event.run_seq
            ),
        ));
    }

    event_view
        .as_object_mut()
        .expect("event object was checked above")
        .remove("run_seq")
        .ok_or_else(|| invalid_journal(path, "legacy event has no run_seq"))?;
    if digest_json(&event_view, path)? != record.draft_digest {
        return Err(invalid_journal(
            path,
            format!(
                "legacy draft digest mismatch at run_seq {}",
                record.event.run_seq
            ),
        ));
    }
    Ok(())
}

fn digest_json(value: &Value, path: &Path) -> Result<Digest, AgentJournalStoreError> {
    let bytes = serde_jcs::to_vec(value)
        .map_err(|error| invalid_journal(path, format!("could not canonicalize JSON: {error}")))?;
    Ok(Digest::sha256(bytes))
}

fn invalid_journal(path: &Path, message: impl std::fmt::Display) -> AgentJournalStoreError {
    AgentJournalStoreError::InvalidData(format!("{}: {message}", path.display()))
}

fn system_time_unix_ms(value: std::time::SystemTime) -> Option<i64> {
    let milliseconds = value
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_millis();
    i64::try_from(milliseconds).ok()
}

#[async_trait]
impl AgentSessionJournalStore for FileAgentJournalStore {
    async fn load_session(
        &self,
        session_id: &AgentSessionId,
    ) -> Result<Vec<AgentSessionRecord>, AgentSessionError> {
        self.load_session_trace(session_id)
            .await?
            .into_records(session_id)
    }

    async fn load_session_trace(
        &self,
        session_id: &AgentSessionId,
    ) -> Result<ValidatedSessionTrace, AgentSessionError> {
        let session_id = session_id.clone();
        self.session_blocking(move |store| store.load_session_sync(&session_id))
            .await
    }

    async fn append(
        &self,
        draft: AgentSessionEventDraft,
    ) -> Result<AgentSessionAppend, AgentSessionError> {
        self.session_blocking(move |store| {
            store
                .require_writer()
                .map_err(AgentSessionError::StoreUnavailable)?;
            draft.validate()?;
            let draft_digest = draft.digest()?;
            let _guard = store.writer_gate.lock().map_err(|_| {
                AgentSessionError::StoreUnavailable("writer lock poisoned".to_owned())
            })?;
            // Validate the entire persisted prefix once under the writer lock,
            // including on retries. Only the newly sealed record can be added.
            let mut records = store
                .load_session_sync(&draft.session_id)?
                .into_records(&draft.session_id)?;
            if let Some(existing) = records
                .iter()
                .find(|record| record.event_id == draft.event_id)
            {
                return if existing.draft_digest == draft_digest {
                    Ok(AgentSessionAppend {
                        record: existing.clone(),
                        exact_duplicate: true,
                    })
                } else {
                    Err(AgentSessionError::EventConflict(draft.event_id))
                };
            }
            let session_id = draft.session_id.clone();
            let record = AgentSessionRecord::seal(draft, records.len() as u64 + 1)?;
            records.push(record.clone());
            store.persist_validated_session_sync(&session_id, &records)?;
            Ok(AgentSessionAppend {
                record,
                exact_duplicate: false,
            })
        })
        .await
    }
}

#[async_trait]
impl ToolEffectJournalStore for FileAgentJournalStore {
    async fn load_effect(
        &self,
        key: &ToolEffectKey,
    ) -> Result<Vec<ToolEffectJournalRecord>, ToolEffectError> {
        let key = key.clone();
        self.effect_blocking(move |store| {
            let records = store.decode_effect_sync(&key)?;
            replay_tool_effect(&key, &records)?;
            Ok(records)
        })
        .await
    }

    async fn append(
        &self,
        expected_previous: u64,
        draft: ToolEffectEventDraft,
    ) -> Result<ToolEffectAppend, ToolEffectError> {
        self.effect_blocking(move |store| {
            store
                .require_writer()
                .map_err(ToolEffectError::StoreUnavailable)?;
            draft.validate()?;
            let _guard = store.lock_effect(&draft.key)?;
            let mut records = store.decode_effect_sync(&draft.key)?;
            if let Some(existing) = records
                .iter()
                .find(|record| record.event_id == draft.event_id)
            {
                replay_tool_effect(&draft.key, &records)?;
                return if existing.draft_digest == draft.digest()? {
                    Ok(ToolEffectAppend {
                        record: existing.clone(),
                        exact_duplicate: true,
                    })
                } else {
                    Err(ToolEffectError::EventConflict(draft.event_id))
                };
            }
            let actual_previous = records.len() as u64;
            if actual_previous != expected_previous {
                replay_tool_effect(&draft.key, &records)?;
                return Err(ToolEffectError::SequenceConflict {
                    key: draft.key,
                    expected_previous,
                    actual_previous,
                });
            }
            let key = draft.key.clone();
            let record = ToolEffectJournalRecord::seal(draft, actual_previous + 1)?;
            records.push(record.clone());
            store.write_effect_sync(&key, &records)?;
            Ok(ToolEffectAppend {
                record,
                exact_duplicate: false,
            })
        })
        .await
    }

    async fn try_start_policy(
        &self,
        effect: &PreparedToolEffect,
        prepared_id: ToolEffectEventId,
        invoked_id: ToolEffectEventId,
        attempt_id: ToolEffectAttemptId,
    ) -> Result<ToolPolicyStart, ToolEffectError> {
        let effect = effect.clone();
        self.effect_blocking(move |store| {
            store
                .require_writer()
                .map_err(ToolEffectError::StoreUnavailable)?;
            let key = effect.key();
            let _guard = store.lock_effect(&key)?;
            let mut records = store.decode_effect_sync(&key)?;
            if !records.is_empty() {
                replay_tool_effect(&key, &records)?;
                return Err(ToolEffectError::SequenceConflict {
                    key,
                    expected_previous: 0,
                    actual_previous: records.len() as u64,
                });
            }
            for (event_id, payload) in [
                (prepared_id, ToolEffectEvent::Prepared { effect }),
                (
                    invoked_id,
                    ToolEffectEvent::Invoked {
                        attempt_id,
                        authorization: ToolAuthorizationEvidence::Policy,
                    },
                ),
            ] {
                records.push(ToolEffectJournalRecord::seal(
                    ToolEffectEventDraft {
                        event_id,
                        key: key.clone(),
                        payload,
                    },
                    records.len() as u64 + 1,
                )?);
            }
            store.write_effect_sync(&key, &records)?;
            Ok(ToolPolicyStart::Invoked)
        })
        .await
    }

    async fn append_observation(
        &self,
        expected_previous: u64,
        key: &ToolEffectKey,
        observed_id: ToolEffectEventId,
        committed_id: ToolEffectEventId,
        outcome: ToolOutcome,
    ) -> Result<ToolObservationStatus, ToolEffectError> {
        let key = key.clone();
        self.effect_blocking(move |store| {
            store
                .require_writer()
                .map_err(ToolEffectError::StoreUnavailable)?;
            if matches!(outcome, ToolOutcome::UnknownEffect { .. }) {
                return Err(ToolEffectError::InvalidEvent(
                    "unknown effect cannot be committed as an observation".to_owned(),
                ));
            }
            let outcome_digest = outcome
                .digest()
                .map_err(|error| ToolEffectError::InvalidEvent(error.message))?;
            let _guard = store.lock_effect(&key)?;
            let mut records = store.decode_effect_sync(&key)?;
            let actual_previous = records.len() as u64;
            if actual_previous != expected_previous {
                replay_tool_effect(&key, &records)?;
                return Err(ToolEffectError::SequenceConflict {
                    key,
                    expected_previous,
                    actual_previous,
                });
            }
            // Neither record is visible until the complete trace (including
            // both event identities and the outcome digest) passes replay.
            for (event_id, payload) in [
                (observed_id, ToolEffectEvent::Observed { outcome }),
                (committed_id, ToolEffectEvent::Committed { outcome_digest }),
            ] {
                records.push(ToolEffectJournalRecord::seal(
                    ToolEffectEventDraft {
                        event_id,
                        key: key.clone(),
                        payload,
                    },
                    records.len() as u64 + 1,
                )?);
            }
            store.write_effect_sync(&key, &records)?;
            Ok(ToolObservationStatus::Committed)
        })
        .await
    }
}

impl GenericAgentCheckpointStore for FileAgentJournalStore {
    fn load_run(
        &self,
        run_id: &RunId,
    ) -> Result<Option<StoredGenericAgentRun>, GenericCheckpointError> {
        self.load_generic_checkpoint_sync(run_id)
    }

    fn create_run(
        &self,
        registration: GenericAgentRunRegistration,
    ) -> Result<CreateGenericRunOutcome, GenericCheckpointError> {
        self.require_writer().map_err(checkpoint_unavailable)?;
        registration.validate()?;
        let run_id = registration.run_id().clone();
        let _guard = self
            .writer_gate
            .lock()
            .map_err(|_| checkpoint_unavailable("writer lock poisoned"))?;
        if let Some(existing) = self.load_generic_checkpoint_sync(&run_id)? {
            return if existing.registration == registration {
                Ok(CreateGenericRunOutcome::ExactExisting)
            } else {
                Err(GenericCheckpointError::RunConflict(run_id))
            };
        }
        self.write_generic_checkpoint_sync(&StoredGenericAgentRun {
            registration,
            records: Vec::new(),
        })?;
        Ok(CreateGenericRunOutcome::Created)
    }

    fn append(
        &self,
        run_id: &RunId,
        expected_previous: u64,
        draft: GenericCheckpointDraft,
    ) -> Result<AppendGenericCheckpointOutcome, GenericCheckpointError> {
        self.require_writer().map_err(checkpoint_unavailable)?;
        draft.validate()?;
        if draft.run_id != *run_id {
            return Err(GenericCheckpointError::InvalidData(
                "checkpoint append crossed a Run boundary".to_owned(),
            ));
        }
        let _guard = self
            .writer_gate
            .lock()
            .map_err(|_| checkpoint_unavailable("writer lock poisoned"))?;
        let mut run = self
            .decode_generic_checkpoint_sync(run_id)?
            .ok_or_else(|| GenericCheckpointError::RunNotFound(run_id.clone()))?;
        if let Some(existing) = run
            .records
            .iter()
            .find(|record| record.event_id == draft.event_id)
        {
            run.validate()?;
            return if existing.draft_digest == draft.digest()? {
                Ok(AppendGenericCheckpointOutcome::ExactDuplicate)
            } else {
                Err(GenericCheckpointError::EventConflict(draft.event_id))
            };
        }
        // The last record's sequence is untrusted until full replay.
        let actual_previous = run.records.len() as u64;
        if actual_previous != expected_previous {
            run.validate()?;
            return Err(GenericCheckpointError::SequenceConflict {
                run_id: run_id.clone(),
                expected_previous,
                actual_previous,
            });
        }
        let record = GenericCheckpointRecord::seal(draft, actual_previous + 1)?;
        run.records.push(record);
        self.write_generic_checkpoint_sync(&run)?;
        Ok(AppendGenericCheckpointOutcome::Appended)
    }
}

fn sequence_conflict(
    run_id: &RunId,
    expected_previous: u64,
    actual_previous: u64,
    incoming: u64,
) -> AgentJournalStoreError {
    AgentJournalStoreError::SequenceConflict {
        run_id: run_id.clone(),
        expected_previous,
        actual_previous,
        incoming,
    }
}

fn unavailable(error: impl std::fmt::Display) -> AgentJournalStoreError {
    AgentJournalStoreError::Unavailable(error.to_string())
}

fn session_unavailable(error: impl std::fmt::Display) -> AgentSessionError {
    AgentSessionError::StoreUnavailable(error.to_string())
}

fn effect_unavailable(error: impl std::fmt::Display) -> ToolEffectError {
    ToolEffectError::StoreUnavailable(error.to_string())
}

fn checkpoint_unavailable(error: impl std::fmt::Display) -> GenericCheckpointError {
    GenericCheckpointError::Unavailable(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use orchestral_core::tool_protocol::ToolCallId;

    #[test]
    fn unrelated_effect_paths_can_be_locked_while_the_same_path_stays_exclusive() {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = FileAgentJournalStore::open(&root).unwrap();
        let clone = store.clone();
        let key = |i| ToolEffectKey::new(RunId::new("one"), ToolCallId::new(format!("read-{i}")));
        let _held = store.lock_effect(&key(0)).unwrap();
        assert!(matches!(
            clone.effect_writer_gate(&key(0)).try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ));
        assert!((1..64).any(|i| clone.effect_writer_gate(&key(i)).try_lock().is_ok()));
        fs::remove_dir(root).unwrap();
    }
}
