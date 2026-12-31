//! Append-only Agent Session facts used to reconstruct model context.
//!
//! Agent Run lifecycle remains in `agent_protocol`. This journal owns the
//! cross-Run conversation projection: committed user input, final assistant
//! output, atomic Tool call/result exchanges, and traceable compaction.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use crate::agent_protocol::wire::{AgentSessionId, ArtifactRefWithDigest, Digest, RunId};
use crate::model_protocol::{
    ModelContent, ModelMessage, ModelRequestId, ModelRole, ModelToolCallId, ModelUsage,
};
use crate::skill_protocol::SkillLoad;
use crate::tool_protocol::ToolCallId;

macro_rules! string_id {
    ($name:ident) => {
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }

            pub fn is_empty(&self) -> bool {
                self.0.trim().is_empty()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(&self.0)
            }
        }
    };
}

string_id!(AgentSessionEventId);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionSourceRange {
    pub first_session_seq: u64,
    pub last_session_seq: u64,
}

impl SessionSourceRange {
    pub fn validate(&self) -> Result<(), AgentSessionError> {
        if self.first_session_seq == 0 || self.last_session_seq < self.first_session_seq {
            return Err(AgentSessionError::InvalidEvent(
                "compaction source range must be non-empty and ordered".to_owned(),
            ));
        }
        Ok(())
    }

    pub fn contains(&self, sequence: u64) -> bool {
        (self.first_session_seq..=self.last_session_seq).contains(&sequence)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
#[non_exhaustive]
pub enum AgentSessionEvent {
    RunInputCommitted {
        message: ModelMessage,
    },
    /// Assistant Tool calls and their Tool results are one atomic journal fact,
    /// so Context projection can never retain only one half of the exchange.
    ToolExchangeCommitted {
        request_id: ModelRequestId,
        assistant: ModelMessage,
        tool: ModelMessage,
        /// Artifact identities are retained even when ordinary history would
        /// otherwise be evicted. Every entry must also occur in `tool`.
        retained_artifacts: Vec<ArtifactRefWithDigest>,
        #[serde(default)]
        usage: Option<ModelUsage>,
    },
    /// Host safety fact emitted when an effect may have happened but cannot be
    /// observed authoritatively. It remains pinned until a future explicit
    /// reconciliation protocol supersedes it.
    EffectUncertaintyCommitted {
        effect_call_id: ToolCallId,
        model_call_id: ModelToolCallId,
        tool_name: String,
        message: String,
    },
    RunOutputCommitted {
        request_id: ModelRequestId,
        message: ModelMessage,
        #[serde(default)]
        usage: Option<ModelUsage>,
    },
    /// The model produced an answer but the Host could not verify the required
    /// command at this point. Preserve the original for audit and presentation.
    /// A later turn must not replay it as an accepted Assistant answer.
    RunOutputUnverified {
        request_id: ModelRequestId,
        message: ModelMessage,
        #[serde(default)]
        usage: Option<ModelUsage>,
        issue: String,
    },
    /// A Skill is context data, not a Tool exchange. Persisting the immutable
    /// package makes replay independent from a mutable filesystem.
    SkillLoaded {
        load: Box<SkillLoad>,
    },
    CompactionCommitted {
        source: SessionSourceRange,
        source_digest: Digest,
        policy_digest: Digest,
        summary_config_digest: Digest,
        summary: ModelMessage,
        strategy: String,
        #[serde(default)]
        model: Option<String>,
        version: String,
    },
    /// Durable pressure relief for a long-running Run. Unlike ordinary
    /// historical compaction, this may shadow only complete Tool exchanges
    /// from the same Run. User input, loaded Skills, safety facts, and
    /// artifact-bearing exchanges remain verbatim.
    ActiveRunCompactionCommitted {
        source: SessionSourceRange,
        source_digest: Digest,
        policy_digest: Digest,
        summary_config_digest: Digest,
        summary: ModelMessage,
        strategy: String,
        #[serde(default)]
        model: Option<String>,
        version: String,
    },
}

impl AgentSessionEvent {
    pub fn validate(&self) -> Result<(), AgentSessionError> {
        match self {
            Self::RunInputCommitted { message } => {
                validate_message(message)?;
                if message.role != ModelRole::User {
                    return Err(AgentSessionError::InvalidEvent(
                        "Run input must be a User model message".to_owned(),
                    ));
                }
            }
            Self::RunOutputUnverified { issue, .. } if issue.trim().is_empty() => {
                return Err(AgentSessionError::InvalidEvent(
                    "Unverified output requires a Host verification issue".to_owned(),
                ));
            }
            Self::RunOutputUnverified {
                request_id,
                message,
                ..
            }
            | Self::RunOutputCommitted {
                request_id,
                message,
                ..
            } => {
                if request_id.is_empty() {
                    return Err(AgentSessionError::InvalidEvent(
                        "Run output requires a model request identity".to_owned(),
                    ));
                }
                validate_message(message)?;
                if message.role != ModelRole::Assistant
                    || message.content.iter().any(|content| {
                        matches!(
                            content,
                            ModelContent::ToolCall { .. } | ModelContent::ToolResult { .. }
                        )
                    })
                {
                    return Err(AgentSessionError::InvalidEvent(
                        "Run output must be a final Assistant message without Tool blocks"
                            .to_owned(),
                    ));
                }
            }
            Self::ToolExchangeCommitted {
                request_id,
                assistant,
                tool,
                retained_artifacts,
                ..
            } => {
                if request_id.is_empty() {
                    return Err(AgentSessionError::InvalidEvent(
                        "Tool exchange requires a model request identity".to_owned(),
                    ));
                }
                validate_tool_exchange(assistant, tool)?;
                validate_retained_artifacts(tool, retained_artifacts)?;
            }
            Self::EffectUncertaintyCommitted {
                effect_call_id,
                model_call_id,
                tool_name,
                message,
            } => {
                if effect_call_id.is_empty()
                    || model_call_id.is_empty()
                    || tool_name.trim().is_empty()
                    || message.trim().is_empty()
                {
                    return Err(AgentSessionError::InvalidEvent(
                        "effect uncertainty requires call identities, Tool name, and message"
                            .to_owned(),
                    ));
                }
            }
            Self::SkillLoaded { load } => load
                .validate()
                .map_err(|error| AgentSessionError::InvalidEvent(error.to_string()))?,
            Self::CompactionCommitted {
                source,
                source_digest,
                policy_digest,
                summary_config_digest,
                summary,
                strategy,
                model,
                version,
            }
            | Self::ActiveRunCompactionCommitted {
                source,
                source_digest,
                policy_digest,
                summary_config_digest,
                summary,
                strategy,
                model,
                version,
            } => {
                source.validate()?;
                if !source_digest.is_sha256()
                    || !policy_digest.is_sha256()
                    || !summary_config_digest.is_sha256()
                    || strategy.trim().is_empty()
                    || version.trim().is_empty()
                    || model.as_ref().is_some_and(|model| model.trim().is_empty())
                {
                    return Err(AgentSessionError::InvalidEvent(
                        "compaction requires source, policy, and summary config digests, strategy, and version"
                            .to_owned(),
                    ));
                }
                validate_message(summary)?;
                // Existing journals used System summaries. Keep those records
                // readable; new history summaries can use Assistant authority
                // without introducing Tool calls or provider continuation state.
                if !matches!(summary.role, ModelRole::System | ModelRole::Assistant)
                    || summary
                        .content
                        .iter()
                        .any(|content| !matches!(content, ModelContent::Text { .. }))
                {
                    return Err(AgentSessionError::InvalidEvent(
                        "compaction summary must be a System or Assistant text message".to_owned(),
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentSessionEventDraft {
    pub event_id: AgentSessionEventId,
    pub session_id: AgentSessionId,
    pub run_id: RunId,
    pub payload: AgentSessionEvent,
}

impl AgentSessionEventDraft {
    pub fn validate(&self) -> Result<(), AgentSessionError> {
        if self.event_id.is_empty() || self.session_id.is_empty() || self.run_id.is_empty() {
            return Err(AgentSessionError::InvalidEvent(
                "Session event identities must not be empty".to_owned(),
            ));
        }
        self.payload.validate()
    }

    pub fn digest(&self) -> Result<Digest, AgentSessionError> {
        canonical_digest(self)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentSessionRecord {
    pub session_seq: u64,
    pub draft_digest: Digest,
    pub event_digest: Digest,
    pub event_id: AgentSessionEventId,
    pub session_id: AgentSessionId,
    pub run_id: RunId,
    pub payload: AgentSessionEvent,
}

#[derive(Serialize)]
struct SessionRecordDigestView<'a> {
    session_seq: u64,
    draft_digest: &'a Digest,
    event_id: &'a AgentSessionEventId,
    session_id: &'a AgentSessionId,
    run_id: &'a RunId,
    payload: &'a AgentSessionEvent,
}

impl AgentSessionRecord {
    // The assigned sequence is unavailable when validating a bare draft.
    // Enforce this on both freshly sealed records and records read from disk.
    fn validate_compaction_position(&self) -> Result<(), AgentSessionError> {
        if let AgentSessionEvent::CompactionCommitted { source, .. }
        | AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } = &self.payload
        {
            if source.last_session_seq >= self.session_seq {
                return Err(AgentSessionError::Corrupt(
                    "compaction cannot shadow itself or future events".to_owned(),
                ));
            }
        }
        Ok(())
    }

    pub fn seal(
        draft: AgentSessionEventDraft,
        session_seq: u64,
    ) -> Result<Self, AgentSessionError> {
        draft.validate()?;
        if session_seq == 0 {
            return Err(AgentSessionError::InvalidEvent(
                "session_seq must be positive".to_owned(),
            ));
        }
        let draft_digest = draft.digest()?;
        let mut record = Self {
            session_seq,
            draft_digest,
            event_digest: Digest::sha256([]),
            event_id: draft.event_id,
            session_id: draft.session_id,
            run_id: draft.run_id,
            payload: draft.payload,
        };
        record.validate_compaction_position()?;
        record.event_digest = record.computed_event_digest()?;
        Ok(record)
    }

    pub fn computed_event_digest(&self) -> Result<Digest, AgentSessionError> {
        canonical_digest(&SessionRecordDigestView {
            session_seq: self.session_seq,
            draft_digest: &self.draft_digest,
            event_id: &self.event_id,
            session_id: &self.session_id,
            run_id: &self.run_id,
            payload: &self.payload,
        })
    }

    pub fn validate(&self) -> Result<(), AgentSessionError> {
        if self.session_seq == 0
            || self.event_id.is_empty()
            || self.session_id.is_empty()
            || self.run_id.is_empty()
            || !self.draft_digest.is_sha256()
            || self.computed_event_digest()? != self.event_digest
        {
            return Err(AgentSessionError::InvalidEvent(
                "Session record identity or digest is invalid".to_owned(),
            ));
        }
        self.payload.validate()?;
        self.validate_compaction_position()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AgentSessionAppend {
    pub record: AgentSessionRecord,
    pub exact_duplicate: bool,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum AgentSessionError {
    #[error("invalid Agent Session event: {0}")]
    InvalidEvent(String),
    #[error("Agent Session event identity conflict: {0}")]
    EventConflict(AgentSessionEventId),
    #[error("Agent Session journal is unavailable: {0}")]
    StoreUnavailable(String),
    #[error("Agent Session journal is corrupt: {0}")]
    Corrupt(String),
}

/// An owned snapshot whose identity, sequence and records have been checked.
/// No mutable access is exposed until the caller consumes the snapshot.
#[derive(Clone)]
pub struct ValidatedSessionTrace {
    event_indices: BTreeMap<AgentSessionEventId, usize>,
    session_id: AgentSessionId,
    records: Vec<AgentSessionRecord>,
}

impl ValidatedSessionTrace {
    /// Check the full trace, even if the caller will project only a prefix.
    pub fn new(
        session_id: &AgentSessionId,
        records: Vec<AgentSessionRecord>,
    ) -> Result<Self, AgentSessionError> {
        let event_indices = checked_event_indices(session_id, &records)?;
        Ok(Self {
            event_indices,
            session_id: session_id.clone(),
            records,
        })
    }

    /// Inspect the checked records without allowing in-place edits.
    pub fn records(&self) -> &[AgentSessionRecord] {
        &self.records
    }

    /// Extend a verified prefix. A failed append or an exact retry leaves the
    /// trace unchanged. Persistent stores must still commit before publication.
    pub fn append(
        &mut self,
        draft: AgentSessionEventDraft,
    ) -> Result<AgentSessionAppend, AgentSessionError> {
        self.append_with(draft, |_, _| Ok(()))
    }

    /// Persist a new sealed record against the checked prefix before updating
    /// either the trace or its event index. Invalid drafts, conflicts and exact
    /// retries never invoke the callback. If it fails the prefix stays intact.
    pub fn append_with(
        &mut self,
        draft: AgentSessionEventDraft,
        persist: impl FnOnce(
            &[AgentSessionRecord],
            &AgentSessionRecord,
        ) -> Result<(), AgentSessionError>,
    ) -> Result<AgentSessionAppend, AgentSessionError> {
        if draft.session_id != self.session_id {
            return Err(AgentSessionError::InvalidEvent(
                "Session append crossed a session boundary".into(),
            ));
        }
        if let Some(index) = self.event_indices.get(&draft.event_id) {
            draft.validate()?;
            let existing = &self.records[*index];
            return if existing.draft_digest == draft.digest()? {
                Ok(AgentSessionAppend {
                    record: existing.clone(),
                    exact_duplicate: true,
                })
            } else {
                Err(AgentSessionError::EventConflict(draft.event_id))
            };
        }
        let record = AgentSessionRecord::seal(draft, self.records.len() as u64 + 1)?;
        persist(&self.records, &record)?;
        self.event_indices
            .insert(record.event_id.clone(), self.records.len());
        self.records.push(record.clone());
        Ok(AgentSessionAppend {
            record,
            exact_duplicate: false,
        })
    }

    /// A store might return a valid trace belonging to another session.
    pub fn into_records(
        self,
        expected: &AgentSessionId,
    ) -> Result<Vec<AgentSessionRecord>, AgentSessionError> {
        if &self.session_id != expected {
            return Err(AgentSessionError::Corrupt(
                "Session trace identity mismatch".into(),
            ));
        }
        Ok(self.records)
    }
}

/// Store assigns `session_seq` atomically and deduplicates exact event drafts.
#[async_trait]
pub trait AgentSessionJournalStore: Send + Sync {
    async fn load_session(
        &self,
        session_id: &AgentSessionId,
    ) -> Result<Vec<AgentSessionRecord>, AgentSessionError>;

    /// Stores that already validate during I/O can return that checked snapshot.
    /// Existing implementations are checked here by default.
    async fn load_session_trace(
        &self,
        session_id: &AgentSessionId,
    ) -> Result<ValidatedSessionTrace, AgentSessionError> {
        ValidatedSessionTrace::new(session_id, self.load_session(session_id).await?)
    }

    async fn append(
        &self,
        draft: AgentSessionEventDraft,
    ) -> Result<AgentSessionAppend, AgentSessionError>;
}

impl dyn AgentSessionJournalStore + '_ {
    /// Read and bind a checked snapshot at the store boundary.
    pub async fn load_checked_session(
        &self,
        session_id: &AgentSessionId,
    ) -> Result<Vec<AgentSessionRecord>, AgentSessionError> {
        self.load_session_trace(session_id)
            .await?
            .into_records(session_id)
    }
}

#[derive(Default)]
pub struct InMemoryAgentSessionJournalStore {
    sessions: RwLock<BTreeMap<AgentSessionId, Vec<AgentSessionRecord>>>,
}

#[async_trait]
impl AgentSessionJournalStore for InMemoryAgentSessionJournalStore {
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
        let records = self
            .sessions
            .read()
            .await
            .get(session_id)
            .cloned()
            .unwrap_or_default();
        ValidatedSessionTrace::new(session_id, records)
    }

    async fn append(
        &self,
        draft: AgentSessionEventDraft,
    ) -> Result<AgentSessionAppend, AgentSessionError> {
        draft.validate()?;
        let draft_digest = draft.digest()?;
        let mut sessions = self.sessions.write().await;
        let records = sessions.entry(draft.session_id.clone()).or_default();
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
        let record = AgentSessionRecord::seal(draft, records.len() as u64 + 1)?;
        records.push(record.clone());
        Ok(AgentSessionAppend {
            record,
            exact_duplicate: false,
        })
    }
}

pub fn validate_session_trace(
    session_id: &AgentSessionId,
    records: &[AgentSessionRecord],
) -> Result<(), AgentSessionError> {
    checked_event_indices(session_id, records).map(|_| ())
}

fn checked_event_indices(
    session_id: &AgentSessionId,
    records: &[AgentSessionRecord],
) -> Result<BTreeMap<AgentSessionEventId, usize>, AgentSessionError> {
    let mut event_ids = BTreeMap::new();
    for (index, record) in records.iter().enumerate() {
        record.validate()?;
        if record.session_id != *session_id
            || record.session_seq != index as u64 + 1
            || event_ids.insert(record.event_id.clone(), index).is_some()
        {
            return Err(AgentSessionError::Corrupt(format!(
                "Session trace diverged at sequence {}",
                index + 1
            )));
        }
    }
    Ok(event_ids)
}

pub fn session_range_digest(
    records: &[AgentSessionRecord],
    source: &SessionSourceRange,
) -> Result<Digest, AgentSessionError> {
    source.validate()?;
    let selected = records
        .iter()
        .filter(|record| source.contains(record.session_seq))
        .collect::<Vec<_>>();
    let expected_len = source.last_session_seq - source.first_session_seq + 1;
    if selected.len() as u64 != expected_len {
        return Err(AgentSessionError::Corrupt(
            "compaction source range is not fully present".to_owned(),
        ));
    }
    canonical_digest(&selected)
}

fn validate_message(message: &ModelMessage) -> Result<(), AgentSessionError> {
    message
        .validate()
        .map_err(|error| AgentSessionError::InvalidEvent(error.to_string()))
}

fn validate_tool_exchange(
    assistant: &ModelMessage,
    tool: &ModelMessage,
) -> Result<(), AgentSessionError> {
    validate_message(assistant)?;
    validate_message(tool)?;
    if assistant.role != ModelRole::Assistant || tool.role != ModelRole::Tool {
        return Err(AgentSessionError::InvalidEvent(
            "Tool exchange roles must be Assistant then Tool".to_owned(),
        ));
    }
    let calls = assistant
        .content
        .iter()
        .filter_map(|content| match content {
            ModelContent::ToolCall { call_id, .. } => Some(call_id.clone()),
            _ => None,
        })
        .collect::<BTreeSet<ModelToolCallId>>();
    let results = tool
        .content
        .iter()
        .filter_map(|content| match content {
            ModelContent::ToolResult { call_id, .. } => Some(call_id.clone()),
            _ => None,
        })
        .collect::<BTreeSet<ModelToolCallId>>();
    if calls.is_empty()
        || calls != results
        || tool
            .content
            .iter()
            .any(|content| !matches!(content, ModelContent::ToolResult { .. }))
    {
        return Err(AgentSessionError::InvalidEvent(
            "Tool calls and Tool results must form one exact, non-empty pair set".to_owned(),
        ));
    }
    Ok(())
}

fn validate_retained_artifacts(
    tool: &ModelMessage,
    retained_artifacts: &[ArtifactRefWithDigest],
) -> Result<(), AgentSessionError> {
    let mut identities = BTreeSet::new();
    for artifact in retained_artifacts {
        artifact
            .validate_integrity()
            .map_err(|error| AgentSessionError::InvalidEvent(error.to_string()))?;
        if !identities.insert(artifact.artifact_ref.as_str()) {
            return Err(AgentSessionError::InvalidEvent(
                "retained Artifact identities must be unique".to_owned(),
            ));
        }
        let expected = serde_json::to_value(artifact)
            .map_err(|error| AgentSessionError::InvalidEvent(error.to_string()))?;
        let present = tool.content.iter().any(|content| {
            matches!(
                content,
                ModelContent::ToolResult { result, .. }
                    if json_contains_value(result, &expected)
            )
        });
        if !present {
            return Err(AgentSessionError::InvalidEvent(
                "retained Artifact must occur in the atomic Tool result".to_owned(),
            ));
        }
    }
    Ok(())
}

fn json_contains_value(value: &serde_json::Value, expected: &serde_json::Value) -> bool {
    if value == expected {
        return true;
    }
    match value {
        serde_json::Value::Array(values) => values
            .iter()
            .any(|candidate| json_contains_value(candidate, expected)),
        serde_json::Value::Object(values) => values
            .values()
            .any(|candidate| json_contains_value(candidate, expected)),
        _ => false,
    }
}

fn canonical_digest<T: Serialize + ?Sized>(value: &T) -> Result<Digest, AgentSessionError> {
    let bytes = serde_jcs::to_vec(value)
        .map_err(|error| AgentSessionError::InvalidEvent(error.to_string()))?;
    Ok(Digest::sha256(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn input_draft(id: &str) -> AgentSessionEventDraft {
        AgentSessionEventDraft {
            event_id: AgentSessionEventId::new(id),
            session_id: AgentSessionId::new("session-1"),
            run_id: RunId::new("run-1"),
            payload: AgentSessionEvent::RunInputCommitted {
                message: ModelMessage::text(ModelRole::User, "hello"),
            },
        }
    }

    #[tokio::test]
    async fn checked_read_binds_the_requested_session_even_for_validated_stores() {
        struct MisroutedStore;

        #[async_trait]
        impl AgentSessionJournalStore for MisroutedStore {
            async fn load_session(
                &self,
                _: &AgentSessionId,
            ) -> Result<Vec<AgentSessionRecord>, AgentSessionError> {
                unreachable!("the store provides a checked snapshot")
            }

            async fn load_session_trace(
                &self,
                _: &AgentSessionId,
            ) -> Result<ValidatedSessionTrace, AgentSessionError> {
                let record = AgentSessionRecord::seal(input_draft("input"), 1)?;
                ValidatedSessionTrace::new(&AgentSessionId::new("session-1"), vec![record])
            }

            async fn append(
                &self,
                _: AgentSessionEventDraft,
            ) -> Result<AgentSessionAppend, AgentSessionError> {
                unreachable!()
            }
        }

        let store: &dyn AgentSessionJournalStore = &MisroutedStore;
        let id = AgentSessionId::new("session-1");
        let other = AgentSessionId::new("session-2");
        assert_eq!(store.load_checked_session(&id).await.unwrap().len(), 1);
        assert!(matches!(
            store.load_checked_session(&other).await,
            Err(AgentSessionError::Corrupt(_))
        ));
        assert!(ValidatedSessionTrace::new(&id, vec![])
            .unwrap()
            .into_records(&other)
            .is_err());
    }

    #[test]
    fn validated_snapshot_checks_the_entire_suffix() {
        let id = AgentSessionId::new("session-1");
        let first = AgentSessionRecord::seal(input_draft("first"), 1).unwrap();
        let mut second = AgentSessionRecord::seal(input_draft("second"), 2).unwrap();
        assert!(ValidatedSessionTrace::new(&id, vec![first.clone(), second.clone()]).is_ok());
        second.run_id = RunId::new("changed");
        assert!(ValidatedSessionTrace::new(&id, vec![first, second]).is_err());
    }

    #[test]
    fn extending_a_checked_session_preserves_its_prefix_on_invalid_input() {
        let draft = input_draft("first");
        let id = draft.session_id.clone();
        let record = AgentSessionRecord::seal(draft.clone(), 1).unwrap();
        let mut trace = ValidatedSessionTrace::new(&id, vec![record.clone()]).unwrap();
        let another = AgentSessionEventDraft {
            session_id: AgentSessionId::new("other"),
            ..input_draft("second")
        };
        assert!(trace.append(another).is_err());
        let conflict = AgentSessionEventDraft {
            run_id: RunId::new("other"),
            ..draft.clone()
        };
        assert!(matches!(
            trace.append(conflict),
            Err(AgentSessionError::EventConflict(_))
        ));
        assert!(trace.append(draft).unwrap().exact_duplicate);
        assert_eq!(trace.records(), &[record]);
        assert_eq!(
            trace
                .append(input_draft("second"))
                .unwrap()
                .record
                .session_seq,
            2
        );
        validate_session_trace(&id, trace.records()).unwrap();
    }

    #[test]
    fn failed_publication_does_not_advance_the_trace_or_reserve_an_event_id() {
        let first = AgentSessionRecord::seal(input_draft("first"), 1).unwrap();
        let mut trace = ValidatedSessionTrace::new(&first.session_id, vec![first.clone()]).unwrap();
        let second = input_draft("second");
        let error = trace.append_with(second.clone(), |prefix, candidate| {
            assert_eq!(prefix, std::slice::from_ref(&first));
            assert_eq!(candidate.session_seq, 2);
            Err(AgentSessionError::StoreUnavailable("write failed".into()))
        });
        assert!(matches!(error, Err(AgentSessionError::StoreUnavailable(_))));
        assert_eq!(trace.records(), &[first]);
        let saved = trace.append(second.clone()).unwrap();
        assert!(!saved.exact_duplicate);
        assert_eq!(saved.record.session_seq, 2);
        let duplicate = trace
            .append_with(second, |_, _| panic!("duplicate write"))
            .unwrap();
        assert!(duplicate.exact_duplicate);
        assert_eq!(duplicate.record, saved.record);
    }

    #[tokio::test]
    async fn exact_event_retry_is_deduplicated_before_sequence_assignment() {
        let store = InMemoryAgentSessionJournalStore::default();
        let first = store.append(input_draft("input-1")).await.unwrap();
        let duplicate = store.append(input_draft("input-1")).await.unwrap();
        assert!(!first.exact_duplicate);
        assert!(duplicate.exact_duplicate);
        assert_eq!(first.record, duplicate.record);
        assert_eq!(
            store
                .load_session(&AgentSessionId::new("session-1"))
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn tool_exchange_rejects_orphan_results() {
        let event = AgentSessionEvent::ToolExchangeCommitted {
            request_id: ModelRequestId::new("request-1"),
            assistant: ModelMessage {
                role: ModelRole::Assistant,
                content: vec![ModelContent::ToolCall {
                    call_id: ModelToolCallId::new("call-1"),
                    name: "echo".to_owned(),
                    arguments: json!({}),
                    extensions: Default::default(),
                }],
            },
            tool: ModelMessage {
                role: ModelRole::Tool,
                content: vec![ModelContent::ToolResult {
                    call_id: ModelToolCallId::new("different-call"),
                    result: json!({}),
                    is_error: false,
                }],
            },
            retained_artifacts: Vec::new(),
            usage: None,
        };
        assert!(event.validate().is_err());
    }

    #[test]
    fn retained_artifact_must_be_digest_bound_inside_the_atomic_tool_result() {
        let artifact = ArtifactRefWithDigest {
            artifact_ref: crate::agent_protocol::wire::ArtifactRef::new("artifact-1"),
            digest: Digest::sha256("artifact-bytes"),
        };
        let event = AgentSessionEvent::ToolExchangeCommitted {
            request_id: ModelRequestId::new("request-1"),
            assistant: ModelMessage {
                role: ModelRole::Assistant,
                content: vec![ModelContent::ToolCall {
                    call_id: ModelToolCallId::new("call-1"),
                    name: "read".to_owned(),
                    arguments: serde_json::json!({}),
                    extensions: Default::default(),
                }],
            },
            tool: ModelMessage {
                role: ModelRole::Tool,
                content: vec![ModelContent::ToolResult {
                    call_id: ModelToolCallId::new("call-1"),
                    result: serde_json::json!({"artifact": artifact.clone()}),
                    is_error: false,
                }],
            },
            retained_artifacts: vec![artifact.clone()],
            usage: None,
        };
        assert!(event.validate().is_ok());

        let mut mismatched = event;
        if let AgentSessionEvent::ToolExchangeCommitted {
            retained_artifacts, ..
        } = &mut mismatched
        {
            retained_artifacts[0].digest = Digest::sha256("different-bytes");
        }
        assert!(mismatched.validate().is_err());
    }

    #[test]
    fn compaction_rejects_an_unbound_summary_configuration() {
        let event = AgentSessionEvent::CompactionCommitted {
            source: SessionSourceRange {
                first_session_seq: 1,
                last_session_seq: 2,
            },
            source_digest: Digest::sha256("source"),
            policy_digest: Digest::sha256("policy"),
            summary_config_digest: Digest::new("not-a-digest"),
            summary: ModelMessage::text(ModelRole::System, "summary"),
            strategy: "extractive".to_owned(),
            model: None,
            version: "1".to_owned(),
        };
        assert!(event.validate().is_err());
    }

    #[test]
    fn compaction_accepts_legacy_and_history_text_but_not_instructions_or_opaque_state() {
        let event = |summary| AgentSessionEvent::ActiveRunCompactionCommitted {
            source: SessionSourceRange {
                first_session_seq: 2,
                last_session_seq: 3,
            },
            source_digest: Digest::sha256("source"),
            policy_digest: Digest::sha256("policy"),
            summary_config_digest: Digest::sha256("summary-config"),
            summary,
            strategy: "extractive".to_owned(),
            model: None,
            version: "6".to_owned(),
        };
        for role in [ModelRole::System, ModelRole::Assistant] {
            assert!(event(ModelMessage::text(role, "Earlier observations"))
                .validate()
                .is_ok());
        }
        assert!(
            event(ModelMessage::text(ModelRole::User, "New instructions"))
                .validate()
                .is_err()
        );
        for content in [
            ModelContent::Data {
                media_type: "application/json".to_owned(),
                value: serde_json::json!({"observation": 1}),
            },
            ModelContent::Continuation {
                namespace: "fixture/continuation".to_owned(),
                value: serde_json::json!({"opaque": 1}),
            },
        ] {
            assert!(event(ModelMessage {
                role: ModelRole::Assistant,
                content: vec![content],
            })
            .validate()
            .is_err());
        }
    }
}
