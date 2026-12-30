//! Provider-private write-ahead journal for the in-process Generic Agent.
//!
//! This journal is deliberately separate from the Host Agent journal. The
//! Host journal proves public protocol state; this journal proves whether the
//! Generic Agent may safely reconstruct private model-loop work after restart.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::RwLock;

use crate::session_context::observed_prefix::{ContextPlanningTrace, ObservedPrefixAnchor};
use orchestral_core::agent_protocol::wire::{
    AgentAdmission, AgentCommand, AgentCommandEnvelope, AgentEvent, AgentEventDraft, AgentEventId,
    AgentExecutionRef, AgentStartRequest, CommandId, Digest, ProviderCommandOutcome, RunId,
};
use orchestral_core::agent_session::SessionSourceRange;
use orchestral_core::model_protocol::{
    ModelContent, ModelFinishReason, ModelRequestId, ModelToolCallId, ModelUsage,
};
use orchestral_core::tool_protocol::ApprovalCapability;
use serde::{Deserialize, Serialize};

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

string_id!(GenericCheckpointEventId);

/// Immutable Generic Agent identity bound before any model attempt begins.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenericAgentRunRegistration {
    pub request: AgentStartRequest,
    pub execution: AgentExecutionRef,
    pub admission: AgentAdmission,
    /// Binds the model contract, system prompt, Host Tool authority and
    /// schemas, Skill catalog, and loop limits that determine reconstructed
    /// execution.
    pub config_digest: Digest,
}

/// One model Tool call reconstructed from the canonical streaming protocol.
/// Raw argument bytes are retained so recovery can apply the same JSON/schema
/// validation without asking the model to repeat the call.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenericObservedToolCall {
    pub call_id: ModelToolCallId,
    pub name: String,
    #[serde(default)]
    pub arguments: String,
    #[serde(default)]
    pub extensions: BTreeMap<String, serde_json::Value>,
    pub ended: bool,
}

/// Durable aggregate produced only after a valid terminal Model stream event
/// has been observed. It is Provider-private execution state, not a public
/// Agent event and not a claim that any Tool effect has occurred.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenericModelObservation {
    pub finish_reason: ModelFinishReason,
    #[serde(default)]
    pub response: String,
    /// Provider-owned message state, separate from visible text and Tool data.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub continuation: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub usage: Option<ModelUsage>,
    #[serde(default)]
    pub tool_calls: Vec<GenericObservedToolCall>,
}

/// Opaque selection constraints for a command across turns. These
/// identify what a retry must cover, never proof that a test passed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum GenericTestSelection {
    /// Runner-qualified identities for a bounded selection.
    Cases(BTreeSet<Digest>),
    /// Larger selections require the exact same canonical suite.
    Exact(Digest),
    /// Multiple unresolved suites cannot be represented within the identity
    /// bound. Preserve the uncertainty instead of dropping a constraint.
    ReviewRequired,
}

impl GenericTestSelection {
    pub(crate) const MAX_CASES: usize = 256;

    pub(crate) fn require_also(&mut self, other: Self) {
        if *self == other {
            return;
        }
        if let (Self::Cases(known), Self::Cases(added)) = (&mut *self, other) {
            known.extend(added);
            if known.len() <= Self::MAX_CASES {
                return;
            }
        }
        // Exact identities do not reveal which tests overlap. Neither a
        // partial set nor one of two distinct digests can prove both suites.
        *self = Self::ReviewRequired;
    }

    fn valid(&self) -> bool {
        match self {
            Self::Cases(cases) => {
                !cases.is_empty()
                    && cases.len() <= Self::MAX_CASES
                    && cases.iter().all(Digest::is_sha256)
            }
            Self::Exact(key) => key.is_sha256(),
            Self::ReviewRequired => true,
        }
    }
}

/// Durable provenance for the exact Session Context projected before one
/// model attempt. The request digest proves bytes; this trace explains which
/// Journal ranges and Host limits produced those bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenericModelContextTrace {
    /// Request-local process IDs used solely to reproduce the input digest.
    /// This is never a source of live process ownership on restart.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub pending_exit_ids: BTreeSet<u64>,
    /// Bounded, workspace-relative input metadata for recorded test identities.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub check_snapshots: BTreeMap<Digest, crate::tool_runtime::test_command::inputs::CheckSnapshot>,
    /// Terminal calls whose complete reports showed no passing tests.
    /// Replay the exact request even if the original artifact is no longer available.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub empty_test_reports: BTreeSet<ModelToolCallId>,
    /// Terminal test calls that predate a workspace edit and have no matching rerun.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub stale_test_reports: BTreeSet<ModelToolCallId>,
    /// Unresolved nonzero test exits except mixed lists classified below.
    /// Failed command identities retain both kinds of failures.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub failed_test_reports: BTreeSet<ModelToolCallId>,
    /// Calls with mixed results, incomplete selections, or a passing
    /// retry after editing the reported failure location. These are
    /// distinct from empty suites.
    /// Like other call IDs, these are local to this Run.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub ambiguous_test_reports: BTreeSet<ModelToolCallId>,
    /// Legacy WAL field. Keep true values intact for digest validation.
    /// New requests always leave this false and omit it from the wire.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reserve_review_step: bool,
    /// Stale test identities, including prior turns. No command text,
    /// output, process handles or cross-Run model call IDs.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub stale_test_commands: BTreeSet<Digest>,
    /// Failed test command identities without a matching successful retry,
    /// including prior turns. Stored separately from Run-local call IDs.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub failed_test_commands: BTreeSet<Digest>,
    /// Incomplete selections (including zero tests) without a matching
    /// retry. No earlier Run's call ID or command text is carried forward.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub incomplete_test_commands: BTreeSet<Digest>,
    /// Complete zero exits eligible for invalidation by a later edit. These
    /// identities cannot satisfy verification on their own.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub fresh_test_commands: BTreeSet<Digest>,
    /// Optional named constraints keyed by the same scoped identities.
    /// Older checkpoints without names retain command-only matching.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub test_selections: BTreeMap<Digest, GenericTestSelection>,
    /// Selection required to resolve a contradictory report. Independent of
    /// any nonzero exit or stale pass previously seen for this same command.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub incomplete_test_selections: BTreeMap<Digest, GenericTestSelection>,
    pub through_session_seq: u64,
    pub included_ranges: Vec<SessionSourceRange>,
    pub deferred_ranges: Vec<SessionSourceRange>,
    pub config_digest: Digest,
    pub history_limit: usize,
    pub used_input_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_estimate: Option<orchestral_core::model_protocol::ModelContextEstimate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planning: Option<ContextPlanningTrace>,
    pub input_budget_tokens: u64,
}

impl GenericModelContextTrace {
    fn has_legacy_review_evidence(&self) -> bool {
        let reports = [
            &self.empty_test_reports,
            &self.stale_test_reports,
            &self.failed_test_reports,
            &self.ambiguous_test_reports,
        ];
        let pending = !self.stale_test_commands.is_empty()
            || !self.failed_test_commands.is_empty()
            || !self.incomplete_test_commands.is_empty()
            || reports.iter().any(|set| !set.is_empty());
        pending
            && reports.iter().enumerate().all(|(index, set)| {
                set.iter().all(|id| !id.is_empty())
                    && reports[..index].iter().all(|other| set.is_disjoint(other))
            })
    }

    pub(crate) fn validate(&self) -> Result<(), GenericCheckpointError> {
        if self.pending_exit_ids.contains(&0) {
            return Err(GenericCheckpointError::InvalidData(
                "invalid pending process ID".to_owned(),
            ));
        }
        // Preserve the evidence checks on earlier reservations. A prior
        // command identity alone did not justify a legacy review.
        let mixed_repair = !self.failed_test_reports.is_empty()
            && !self.failed_test_commands.is_empty()
            && !self.fresh_test_commands.is_empty();
        if self.reserve_review_step
            && ((!mixed_repair
                && self.empty_test_reports.is_empty()
                && self.ambiguous_test_reports.is_empty())
                || !self.has_legacy_review_evidence())
        {
            return Err(GenericCheckpointError::InvalidData(
                "review reservation without a local empty or mixed test".to_owned(),
            ));
        }
        if self.stale_test_commands.iter().any(|key| !key.is_sha256()) {
            return Err(GenericCheckpointError::InvalidData(
                "invalid stale test identity".to_owned(),
            ));
        }
        if self.failed_test_commands.iter().any(|key| !key.is_sha256()) {
            return Err(GenericCheckpointError::InvalidData(
                "invalid failed test identity".to_owned(),
            ));
        }
        if self
            .incomplete_test_commands
            .iter()
            .any(|key| !key.is_sha256())
        {
            return Err(GenericCheckpointError::InvalidData(
                "invalid incomplete test identity".to_owned(),
            ));
        }
        if self
            .incomplete_test_selections
            .iter()
            .any(|(key, selection)| {
                !selection.valid() || !self.incomplete_test_commands.contains(key)
            })
        {
            return Err(GenericCheckpointError::InvalidData(
                "invalid or unscoped incomplete test selection".to_owned(),
            ));
        }
        if self.test_selections.iter().any(|(key, selection)| {
            !selection.valid()
                || !(self.fresh_test_commands.contains(key)
                    || self.stale_test_commands.contains(key)
                    || self.failed_test_commands.contains(key))
        }) {
            return Err(GenericCheckpointError::InvalidData(
                "invalid or unscoped test selection".to_owned(),
            ));
        }
        if self.fresh_test_commands.iter().any(|key| !key.is_sha256())
            || !self
                .fresh_test_commands
                .is_disjoint(&self.incomplete_test_commands)
            || !self
                .fresh_test_commands
                .is_disjoint(&self.failed_test_commands)
            || !self
                .fresh_test_commands
                .is_disjoint(&self.stale_test_commands)
        {
            return Err(GenericCheckpointError::InvalidData(
                "invalid or conflicting fresh test identity".to_owned(),
            ));
        }
        if self.planning.as_ref().is_some_and(|planning| {
            !planning.input.validate()
                || planning.input.raw_estimate_tokens > self.used_input_tokens
                || self.context_estimate.as_ref().is_none_or(|estimate| {
                    planning.input.before_notice_tokens.is_some_and(|base| {
                        planning.input.raw_estimate_tokens.saturating_sub(base) > estimate.tokens
                    })
                })
                || planning
                    .anchor
                    .as_ref()
                    .is_some_and(|anchor| !anchor.validate())
        }) {
            return Err(GenericCheckpointError::InvalidData(
                "invalid context planning provenance".to_owned(),
            ));
        }
        if let Some(estimate) = &self.context_estimate {
            if estimate.accounting
                != orchestral_core::model_protocol::ModelTokenAccounting::Estimated
                || estimate.tokens > self.used_input_tokens
            {
                return Err(GenericCheckpointError::InvalidData(
                    "model Context planning estimate must be marked estimated and within its input bound".to_owned(),
                ));
            }
        }
        if !self.config_digest.is_sha256()
            || self.history_limit == 0
            || self.input_budget_tokens == 0
            || self
                .context_estimate
                .as_ref()
                .map_or(self.used_input_tokens, |estimate| estimate.tokens)
                > self.input_budget_tokens
        {
            return Err(GenericCheckpointError::InvalidData(
                "model Context trace requires a config digest and valid Host limits".to_owned(),
            ));
        }
        let ranges = self
            .included_ranges
            .iter()
            .chain(self.deferred_ranges.iter())
            .collect::<Vec<_>>();
        for range in &ranges {
            range.validate().map_err(invalid_data)?;
            if range.last_session_seq > self.through_session_seq {
                return Err(GenericCheckpointError::InvalidData(
                    "model Context range exceeds its Session Journal cursor".to_owned(),
                ));
            }
        }
        for (index, left) in ranges.iter().enumerate() {
            if ranges.iter().skip(index + 1).any(|right| {
                left.first_session_seq <= right.last_session_seq
                    && right.first_session_seq <= left.last_session_seq
            }) {
                return Err(GenericCheckpointError::InvalidData(
                    "model Context trace ranges must not overlap".to_owned(),
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn observed_prefix(
        &self,
        run_id: &RunId,
        request_id: &ModelRequestId,
        observation: &GenericModelObservation,
        max_output_tokens: Option<u64>,
    ) -> Option<ObservedPrefixAnchor> {
        let planning = self.planning.as_ref()?;
        let input_tokens = observation.usage.as_ref()?.input_tokens?;
        if input_tokens == 0
            || input_tokens > self.used_input_tokens
            || observation
                .usage
                .as_ref()
                .and_then(|usage| usage.output_tokens)
                .zip(max_output_tokens)
                .is_some_and(|(used, cap)| used > cap)
            || !matches!(
                observation.finish_reason,
                ModelFinishReason::Stop | ModelFinishReason::ToolCalls
            )
            || (observation.response.is_empty() && observation.tool_calls.is_empty())
            || observation.tool_calls.iter().any(|call| {
                !call.ended || serde_json::from_str::<serde_json::Value>(&call.arguments).is_err()
            })
        {
            return None;
        }
        Some(ObservedPrefixAnchor {
            run_id: run_id.clone(),
            config_digest: self.config_digest.clone(),
            source_request_id: request_id.clone(),
            input: planning.input.clone(),
            observed_input_tokens: input_tokens,
        })
    }
}

impl GenericModelObservation {
    pub(crate) fn assistant_content(&self) -> Vec<ModelContent> {
        let mut content = Vec::new();
        if !self.response.is_empty() {
            content.push(ModelContent::Text {
                text: self.response.clone(),
            });
        }
        content.extend(self.continuation.iter().map(|(namespace, value)| {
            ModelContent::Continuation {
                namespace: namespace.clone(),
                value: value.clone(),
            }
        }));
        content
    }

    fn validate(&self) -> Result<(), GenericCheckpointError> {
        for content in self.assistant_content() {
            content.validate().map_err(invalid_data)?;
        }
        let mut call_ids = BTreeSet::new();
        if self.tool_calls.iter().any(|call| {
            call.call_id.is_empty()
                || call.name.trim().is_empty()
                || !call_ids.insert(call.call_id.clone())
        }) {
            return Err(GenericCheckpointError::InvalidData(
                "model observation Tool calls require unique identities and names".to_owned(),
            ));
        }
        Ok(())
    }
}

impl GenericAgentRunRegistration {
    pub fn run_id(&self) -> &RunId {
        &self.execution.run_id
    }

    pub fn validate(&self) -> Result<(), GenericCheckpointError> {
        self.request
            .run
            .validate_integrity()
            .map_err(invalid_data)?;
        self.execution.validate_integrity().map_err(invalid_data)?;
        self.admission.validate_integrity().map_err(invalid_data)?;
        if !self.config_digest.is_sha256()
            || self.execution.run_id != self.request.run.spec.run_id
            || self.execution.session_id != self.request.run.spec.session_id
            || self.execution.spec_digest != self.request.run.spec_digest
            || self.execution.binding_ref != self.request.provider_binding
            || self.execution.descriptor_digest != self.request.expected_descriptor_digest
        {
            return Err(GenericCheckpointError::InvalidData(
                "Generic Agent registration identities or config digest do not agree".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Private facts required to distinguish a stable loop boundary from an
/// uncertain model attempt. `ModelAttemptStarted` is written before polling
/// `ModelBackend::start`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
#[non_exhaustive]
// This is a versioned wire contract. Boxing individual fields would change the
// public Rust construction API without changing the serialized representation.
#[allow(clippy::large_enum_variant)]
pub enum GenericCheckpointEvent {
    LoopBoundaryCommitted {
        next_model_round: u64,
        #[serde(default)]
        usage: ModelUsage,
        tool_call_count: u64,
        #[serde(default)]
        last_response: String,
        #[serde(default)]
        supporting_event_ids: Vec<AgentEventId>,
    },
    ModelAttemptStarted {
        round: u64,
        request_id: ModelRequestId,
        request_digest: Digest,
        #[serde(default)]
        max_output_tokens: Option<u64>,
        context: GenericModelContextTrace,
    },
    ModelAttemptObserved {
        round: u64,
        request_id: ModelRequestId,
        observation: GenericModelObservation,
    },
    /// Historical private review request. Retained to verify the WAL of
    /// older Runs. This request may never be replayed on recovery.
    DraftReviewStarted {
        round: u64,
        review_of: ModelRequestId,
        request_id: ModelRequestId,
        request_digest: Digest,
        projected_input_tokens: u64,
        max_output_tokens: u64,
    },
    /// Historical review receipt. Never used to initiate delivery on restart.
    DraftReviewObserved {
        round: u64,
        request_id: ModelRequestId,
        allowed: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<ModelUsage>,
    },
    /// A definite capacity rejection, before any model usage or content.
    /// This closes the attempt without executing tools and durably reserves
    /// a smaller input or output budget, including after restart.
    ModelContextRejected {
        round: u64,
        request_id: ModelRequestId,
        retry_number: u32,
        input_budget_tokens: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output_budget_tokens: Option<u64>,
        error: orchestral_core::model_protocol::ModelError,
    },
    /// A retry within an open logical attempt, before any non-usage event was
    /// observed. Recovery still treats an open attempt as interrupted; this
    /// fact does not authorize replaying a model request after process loss.
    ModelRetryScheduled {
        round: u64,
        request_id: ModelRequestId,
        retry_number: u32,
        delay_ms: u64,
        error: orchestral_core::model_protocol::ModelError,
        /// Last reported usage snapshot of the failed attempt. Missing fields
        /// remain unknown; this does not certify the request's final cost.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        observed_usage: Option<ModelUsage>,
    },
    /// Written before entering the Workflow DAG executor. Once present, a
    /// missing durable Workflow output is intentionally outcome-unknown and
    /// must never be reconstructed by rerunning the DAG.
    WorkflowAttemptStarted {
        round: u64,
        request_id: ModelRequestId,
        call_id: ModelToolCallId,
        arguments_digest: Digest,
    },
    CommandCommitted {
        command: AgentCommandEnvelope,
        outcome: ProviderCommandOutcome,
        #[serde(default)]
        approval_capability: Option<ApprovalCapability>,
    },
    /// Provider drafts are persisted before they enter the live Provider
    /// stream. A delivery batch may contain OutputCommitted followed by the
    /// single terminal DeliveryCommitted event.
    ProviderEventsCommitted { events: Vec<AgentEventDraft> },
}

impl GenericCheckpointEvent {
    fn validate(&self, run_id: &RunId) -> Result<(), GenericCheckpointError> {
        match self {
            Self::ModelContextRejected {
                round,
                request_id,
                retry_number,
                input_budget_tokens,
                output_budget_tokens,
                error,
            } => {
                if *round == 0
                    || round.checked_add(1).is_none()
                    || request_id.is_empty()
                    || *retry_number == 0
                    || *input_budget_tokens == 0
                    || *output_budget_tokens == Some(0)
                    || error.code
                        != orchestral_core::model_protocol::ModelErrorCode::ContextLengthExceeded
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "context recovery requires a definite capacity rejection and positive budget".to_owned(),
                    ));
                }
            }
            Self::ModelRetryScheduled {
                round,
                request_id,
                retry_number,
                delay_ms,
                error,
                ..
            } => {
                if *round == 0
                    || request_id.is_empty()
                    || *retry_number == 0
                    || *delay_ms == 0
                    || !error.retryable
                    || !matches!(
                        error.code,
                        orchestral_core::model_protocol::ModelErrorCode::RateLimited
                            | orchestral_core::model_protocol::ModelErrorCode::Unavailable
                    )
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "model retry requires an attempt identity, delay, and transient error"
                            .to_owned(),
                    ));
                }
            }
            Self::LoopBoundaryCommitted {
                next_model_round,
                supporting_event_ids,
                ..
            } => {
                if *next_model_round == 0
                    || supporting_event_ids.iter().any(AgentEventId::is_empty)
                    || supporting_event_ids.iter().collect::<BTreeSet<_>>().len()
                        != supporting_event_ids.len()
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "loop boundary requires a positive round and unique event references"
                            .to_owned(),
                    ));
                }
            }
            Self::ModelAttemptStarted {
                round,
                request_id,
                request_digest,
                max_output_tokens,
                context,
            } => {
                if *round == 0
                    || request_id.is_empty()
                    || !request_digest.is_sha256()
                    || *max_output_tokens == Some(0)
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "model attempt requires a round, request identity, and digest".to_owned(),
                    ));
                }
                context.validate()?;
            }
            Self::ModelAttemptObserved {
                round,
                request_id,
                observation,
            } => {
                if *round == 0 || request_id.is_empty() {
                    return Err(GenericCheckpointError::InvalidData(
                        "model observation requires a round and request identity".to_owned(),
                    ));
                }
                observation.validate()?;
            }
            Self::DraftReviewStarted {
                round,
                review_of,
                request_id,
                request_digest,
                projected_input_tokens,
                max_output_tokens,
            } => {
                if *round < 2
                    || review_of.is_empty()
                    || request_id.is_empty()
                    || review_of == request_id
                    || !request_digest.is_sha256()
                    || *projected_input_tokens == 0
                    || *max_output_tokens == 0
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "draft review requires distinct request identities, digest and positive token budgets".to_owned(),
                    ));
                }
            }
            Self::DraftReviewObserved {
                round, request_id, ..
            } => {
                if *round < 2 || request_id.is_empty() {
                    return Err(GenericCheckpointError::InvalidData(
                        "draft review observation requires a round and request identity".to_owned(),
                    ));
                }
            }
            Self::WorkflowAttemptStarted {
                round,
                request_id,
                call_id,
                arguments_digest,
            } => {
                if *round == 0
                    || request_id.is_empty()
                    || call_id.is_empty()
                    || !arguments_digest.is_sha256()
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "workflow attempt requires model, call, and argument identities".to_owned(),
                    ));
                }
            }
            Self::CommandCommitted {
                command,
                outcome,
                approval_capability,
            } => {
                command.verify_digest().map_err(invalid_data)?;
                outcome.validate_shape().map_err(invalid_data)?;
                if command.run_id != *run_id {
                    return Err(GenericCheckpointError::InvalidData(
                        "checkpoint command crossed a Run boundary".to_owned(),
                    ));
                }
                let accepted_allow = matches!(
                    (&command.payload, outcome),
                    (
                        orchestral_core::agent_protocol::wire::AgentCommand::ResolveRequest {
                            response: orchestral_core::agent_protocol::wire::RequestResolution::Approval {
                                decision: orchestral_core::agent_protocol::wire::ApprovalDecision::Allow,
                                ..
                            }
                        },
                        ProviderCommandOutcome::Accepted
                    )
                );
                if accepted_allow != approval_capability.is_some()
                    || approval_capability.as_ref().is_some_and(|capability| {
                        capability.claims.binding.run_id != *run_id
                            || !capability.authenticator.is_sha256()
                    })
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "checkpoint approval capability does not match its accepted command"
                            .to_owned(),
                    ));
                }
            }
            Self::ProviderEventsCommitted { events } => {
                if events.is_empty() {
                    return Err(GenericCheckpointError::InvalidData(
                        "Provider event checkpoint batch must not be empty".to_owned(),
                    ));
                }
                let mut event_ids = BTreeSet::new();
                let mut terminal_seen = false;
                for (index, event) in events.iter().enumerate() {
                    event.validate_integrity().map_err(invalid_data)?;
                    if event.run_id != *run_id || !event_ids.insert(&event.event_id) {
                        return Err(GenericCheckpointError::InvalidData(
                            "Provider checkpoint events must be unique and Run-bound".to_owned(),
                        ));
                    }
                    let terminal = is_terminal_event(&event.payload);
                    if terminal_seen || (terminal && index + 1 != events.len()) {
                        return Err(GenericCheckpointError::InvalidData(
                            "terminal Provider event must be the final event in its batch"
                                .to_owned(),
                        ));
                    }
                    terminal_seen = terminal;
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenericCheckpointDraft {
    pub event_id: GenericCheckpointEventId,
    pub run_id: RunId,
    pub payload: GenericCheckpointEvent,
}

impl GenericCheckpointDraft {
    pub fn validate(&self) -> Result<(), GenericCheckpointError> {
        if self.event_id.is_empty() || self.run_id.is_empty() {
            return Err(GenericCheckpointError::InvalidData(
                "Generic checkpoint identities must not be empty".to_owned(),
            ));
        }
        self.payload.validate(&self.run_id)
    }

    pub fn digest(&self) -> Result<Digest, GenericCheckpointError> {
        self.validate()?;
        canonical_digest(self)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenericCheckpointRecord {
    pub checkpoint_seq: u64,
    pub draft_digest: Digest,
    pub event_digest: Digest,
    pub event_id: GenericCheckpointEventId,
    pub run_id: RunId,
    pub payload: GenericCheckpointEvent,
}

#[derive(Serialize)]
struct GenericCheckpointRecordDigestView<'a> {
    checkpoint_seq: u64,
    draft_digest: &'a Digest,
    event_id: &'a GenericCheckpointEventId,
    run_id: &'a RunId,
    payload: &'a GenericCheckpointEvent,
}

impl GenericCheckpointRecord {
    /// Seals one validated private-WAL draft at the store-assigned sequence.
    /// Concrete checkpoint-store plugins use this after enforcing their
    /// compare-and-append boundary.
    pub fn seal(
        draft: GenericCheckpointDraft,
        checkpoint_seq: u64,
    ) -> Result<Self, GenericCheckpointError> {
        draft.validate()?;
        if checkpoint_seq == 0 {
            return Err(GenericCheckpointError::InvalidData(
                "checkpoint sequence must be positive".to_owned(),
            ));
        }
        let draft_digest = draft.digest()?;
        let mut record = Self {
            checkpoint_seq,
            draft_digest,
            event_digest: Digest::sha256([]),
            event_id: draft.event_id,
            run_id: draft.run_id,
            payload: draft.payload,
        };
        record.event_digest = record.computed_event_digest()?;
        Ok(record)
    }

    pub fn validate(&self) -> Result<(), GenericCheckpointError> {
        if self.checkpoint_seq == 0
            || self.event_id.is_empty()
            || self.run_id.is_empty()
            || !self.draft_digest.is_sha256()
            || self.computed_event_digest()? != self.event_digest
        {
            return Err(GenericCheckpointError::InvalidData(
                "Generic checkpoint record identity or digest is invalid".to_owned(),
            ));
        }
        self.payload.validate(&self.run_id)
    }

    fn computed_event_digest(&self) -> Result<Digest, GenericCheckpointError> {
        #[cfg(test)]
        RECORD_DIGESTS.with(|count| count.set(count.get() + 1));
        canonical_digest(&GenericCheckpointRecordDigestView {
            checkpoint_seq: self.checkpoint_seq,
            draft_digest: &self.draft_digest,
            event_id: &self.event_id,
            run_id: &self.run_id,
            payload: &self.payload,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredGenericAgentRun {
    pub registration: GenericAgentRunRegistration,
    pub records: Vec<GenericCheckpointRecord>,
}

impl StoredGenericAgentRun {
    pub fn validate(&self) -> Result<GenericAgentCheckpointProjection, GenericCheckpointError> {
        replay_generic_agent_checkpoint(self)
    }

    pub fn last_checkpoint_seq(&self) -> u64 {
        self.records
            .last()
            .map(|record| record.checkpoint_seq)
            .unwrap_or(0)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct GenericLoopBoundary {
    pub next_model_round: u64,
    pub usage: ModelUsage,
    pub tool_call_count: u64,
    pub last_response: String,
    pub supporting_event_ids: Vec<AgentEventId>,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum GenericCheckpointPhase {
    Prepared,
    Stable(GenericLoopBoundary),
    ModelAttemptOpen {
        boundary: GenericLoopBoundary,
        round: u64,
        request_id: ModelRequestId,
        request_digest: Digest,
    },
    ModelAttemptObserved {
        boundary: GenericLoopBoundary,
        round: u64,
        request_id: ModelRequestId,
        request_digest: Digest,
        observation: GenericModelObservation,
    },
    /// Legacy WAL only. Neither the open request nor its decision authorizes a new action.
    DraftReview {
        round: u64,
        request_id: ModelRequestId,
        observed: bool,
    },
    WorkflowAttemptOpen {
        boundary: GenericLoopBoundary,
        round: u64,
        request_id: ModelRequestId,
        request_digest: Digest,
        observation: GenericModelObservation,
        call_id: ModelToolCallId,
        arguments_digest: Digest,
    },
    Terminal,
}

impl GenericCheckpointPhase {
    pub fn is_stable(&self) -> bool {
        matches!(self, Self::Stable(_))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct GenericAgentCheckpointProjection {
    pub phase: GenericCheckpointPhase,
    pub provider_events: Vec<AgentEventDraft>,
    pub commands: BTreeMap<CommandId, CommandCheckpoint>,
    pub last_checkpoint_seq: u64,
    /// Derived from the last completed request, never cumulative/output usage.
    pub observed_prefix: Option<ObservedPrefixAnchor>,
    pub context_recovery: Option<GenericContextRecovery>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenericContextRecovery {
    /// Consecutive rejected attempts. Zero means generation succeeded; an
    /// input ceiling remains learned only when input reduction was required.
    pub retry_number: u32,
    pub input_budget_tokens: u64,
    pub output_budget_tokens: Option<u64>,
    pub compact_input: bool,
}

impl GenericContextRecovery {
    /// An output-only rejection does not establish a smaller input capacity.
    /// Keep its original input fixed during retry; after success, allow new
    /// observations to use the space released by the smaller output budget.
    pub(crate) fn input_capacity_tokens(&self) -> Option<u64> {
        (self.retry_number > 0 || self.compact_input).then_some(self.input_budget_tokens)
    }

    /// The ceiling is one token below the rejected input; rounding its half
    /// upward recovers half the original rejected input without overflowing.
    pub(crate) fn compaction_target_tokens(&self) -> Option<u64> {
        (self.retry_number > 0 && self.compact_input).then(|| self.input_budget_tokens.div_ceil(2))
    }

    pub(crate) fn generation_observed(&mut self) {
        self.retry_number = 0;
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CommandCheckpoint {
    pub command: AgentCommandEnvelope,
    pub outcome: ProviderCommandOutcome,
    pub approval_capability: Option<ApprovalCapability>,
}

#[cfg(test)]
std::thread_local! {
    static RECORD_DIGESTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Reuse record validation between successive journal snapshots. Retains one
/// successful trace until dropped. The store owns the size and lifetime limits.
#[derive(Default)]
pub struct GenericCheckpointValidationCache {
    records: Vec<GenericCheckpointRecord>,
}

impl GenericCheckpointValidationCache {
    /// Replay the complete state machine for this snapshot.
    pub fn validate(
        &mut self,
        run: &StoredGenericAgentRun,
    ) -> Result<GenericAgentCheckpointProjection, GenericCheckpointError> {
        let validated = self.verified_prefix_len(run);
        let projection = replay_checkpoint(run, validated)?;
        self.records.truncate(validated);
        self.records.extend_from_slice(&run.records[validated..]);
        Ok(projection)
    }

    /// Keep the existing, bounded prefix when the store cannot retain any
    /// more records. Changed entries force a full replay, including digests.
    pub fn validate_without_growth(
        &self,
        run: &StoredGenericAgentRun,
    ) -> Result<GenericAgentCheckpointProjection, GenericCheckpointError> {
        replay_checkpoint(run, self.verified_prefix_len(run))
    }

    fn verified_prefix_len(&self, run: &StoredGenericAgentRun) -> usize {
        // Compare every field, including the payload. A matching event ID,
        // sequence number or stored digest alone cannot establish integrity.
        if run.records.starts_with(&self.records) {
            self.records.len()
        } else {
            0
        }
    }
}

pub fn replay_generic_agent_checkpoint(
    run: &StoredGenericAgentRun,
) -> Result<GenericAgentCheckpointProjection, GenericCheckpointError> {
    replay_checkpoint(run, 0)
}

fn replay_checkpoint(
    run: &StoredGenericAgentRun,
    validated: usize,
) -> Result<GenericAgentCheckpointProjection, GenericCheckpointError> {
    run.registration.validate()?;
    let run_id = run.registration.run_id();
    let mut phase = GenericCheckpointPhase::Prepared;
    let mut provider_events = Vec::new();
    let mut provider_event_digests = BTreeMap::<AgentEventId, Digest>::new();
    let mut commands = BTreeMap::<CommandId, CommandCheckpoint>::new();
    let mut checkpoint_ids = BTreeMap::<GenericCheckpointEventId, Digest>::new();
    let mut last_retry_number = 0_u32;
    let mut observed_prefix = None;
    let mut context_recovery: Option<GenericContextRecovery> = None;
    let mut started_context: Option<(GenericModelContextTrace, Option<u64>)> = None;
    let mut review_allowed = false;
    let mut review_steered = false;

    for (index, record) in run.records.iter().enumerate() {
        if index >= validated {
            record.validate()?;
        }
        let expected_seq = index as u64 + 1;
        if record.run_id != *run_id || record.checkpoint_seq != expected_seq {
            return Err(GenericCheckpointError::InvalidData(format!(
                "Generic checkpoint sequence mismatch at {expected_seq}"
            )));
        }
        if let Some(existing) =
            checkpoint_ids.insert(record.event_id.clone(), record.draft_digest.clone())
        {
            return Err(if existing == record.draft_digest {
                GenericCheckpointError::InvalidData(
                    "stored Generic checkpoint contains a duplicate record".to_owned(),
                )
            } else {
                GenericCheckpointError::EventConflict(record.event_id.clone())
            });
        }
        if matches!(phase, GenericCheckpointPhase::Terminal) {
            return Err(GenericCheckpointError::InvalidData(
                "Generic checkpoint contains facts after terminal".to_owned(),
            ));
        }

        match &record.payload {
            GenericCheckpointEvent::ModelContextRejected {
                round,
                request_id,
                retry_number,
                input_budget_tokens,
                output_budget_tokens,
                ..
            } => {
                let GenericCheckpointPhase::ModelAttemptOpen {
                    boundary,
                    round: open_round,
                    request_id: open_request_id,
                    ..
                } = &phase
                else {
                    return Err(GenericCheckpointError::InvalidData(
                        "context rejection must close an open model attempt".to_owned(),
                    ));
                };
                let (trace, rejected_output) = &started_context.as_ref().ok_or_else(|| {
                    GenericCheckpointError::InvalidData("missing rejected context trace".to_owned())
                })?;
                let planned_input = trace
                    .context_estimate
                    .as_ref()
                    .map_or(trace.used_input_tokens, |estimate| estimate.tokens);
                if round != open_round
                    || request_id != open_request_id
                    || context_recovery
                        .as_ref()
                        .map_or(Some(1), |prior| prior.retry_number.checked_add(1))
                        != Some(*retry_number)
                    || *input_budget_tokens > trace.input_budget_tokens
                    || output_budget_tokens
                        .is_some_and(|output| rejected_output.is_none_or(|prior| output > prior))
                    || !(*input_budget_tokens < planned_input
                        || output_budget_tokens.is_some_and(|output| {
                            rejected_output.is_some_and(|prior| output < prior)
                        }))
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "context recovery must advance its rejection count and reduce the rejected input or output budget".to_owned(),
                    ));
                }
                let mut next = boundary.clone();
                next.next_model_round = round.checked_add(1).ok_or_else(|| {
                    GenericCheckpointError::InvalidData(
                        "context recovery round overflow".to_owned(),
                    )
                })?;
                phase = GenericCheckpointPhase::Stable(next);
                context_recovery = Some(GenericContextRecovery {
                    retry_number: *retry_number,
                    input_budget_tokens: *input_budget_tokens,
                    output_budget_tokens: *output_budget_tokens,
                    compact_input: *input_budget_tokens < planned_input
                        || context_recovery
                            .as_ref()
                            .is_some_and(|prior| prior.compact_input),
                });
            }
            GenericCheckpointEvent::ModelRetryScheduled {
                round,
                request_id,
                retry_number,
                observed_usage,
                ..
            } => {
                if !matches!(&phase, GenericCheckpointPhase::ModelAttemptOpen {
                    round: open_round, request_id: open_request_id, ..
                } if round == open_round && request_id == open_request_id)
                    || last_retry_number.checked_add(1) != Some(*retry_number)
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "model retry must advance the retry sequence of its open attempt"
                            .to_owned(),
                    ));
                }
                last_retry_number = *retry_number;
                if let (Some(usage), GenericCheckpointPhase::ModelAttemptOpen { boundary, .. }) =
                    (observed_usage, &mut phase)
                {
                    for (total, observed) in [
                        (&mut boundary.usage.input_tokens, usage.input_tokens),
                        (&mut boundary.usage.output_tokens, usage.output_tokens),
                    ] {
                        if let Some(observed) = observed {
                            *total = Some(total.unwrap_or(0).saturating_add(observed));
                        }
                    }
                }
            }
            GenericCheckpointEvent::LoopBoundaryCommitted {
                next_model_round,
                usage,
                tool_call_count,
                last_response,
                supporting_event_ids,
            } => {
                match &phase {
                    GenericCheckpointPhase::Prepared if *next_model_round == 1 => {}
                    GenericCheckpointPhase::DraftReview {
                        round,
                        observed: true,
                        ..
                    } if review_steered && round.checked_add(1) == Some(*next_model_round) => {}
                    GenericCheckpointPhase::ModelAttemptOpen { round, .. }
                    | GenericCheckpointPhase::ModelAttemptObserved { round, .. }
                    | GenericCheckpointPhase::WorkflowAttemptOpen { round, .. }
                        if *next_model_round > *round => {}
                    _ => {
                        return Err(GenericCheckpointError::InvalidData(
                            "loop boundary does not close the current checkpoint phase".to_owned(),
                        ))
                    }
                }
                phase = GenericCheckpointPhase::Stable(GenericLoopBoundary {
                    next_model_round: *next_model_round,
                    usage: usage.clone(),
                    tool_call_count: *tool_call_count,
                    last_response: last_response.clone(),
                    supporting_event_ids: supporting_event_ids.clone(),
                });
            }
            GenericCheckpointEvent::ModelAttemptStarted {
                round,
                request_id,
                request_digest,
                max_output_tokens,
                context,
            } => {
                let GenericCheckpointPhase::Stable(boundary) = &phase else {
                    return Err(GenericCheckpointError::InvalidData(
                        "model attempt did not begin at a stable loop boundary".to_owned(),
                    ));
                };
                if *round != boundary.next_model_round {
                    return Err(GenericCheckpointError::InvalidData(
                        "model attempt round does not match the stable boundary".to_owned(),
                    ));
                }
                if context_recovery
                    .as_ref()
                    .and_then(GenericContextRecovery::input_capacity_tokens)
                    .is_some_and(|ceiling| context.input_budget_tokens > ceiling)
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "model retry exceeded its durable recovery input budget".to_owned(),
                    ));
                }
                if context.planning.as_ref().is_some_and(|planning| {
                    context.config_digest != run.registration.config_digest
                        || planning
                            .anchor
                            .as_ref()
                            .is_some_and(|anchor| Some(anchor) != observed_prefix.as_ref())
                }) {
                    return Err(GenericCheckpointError::InvalidData(
                        "context anchor does not match an earlier completed request in this Run"
                            .to_owned(),
                    ));
                }
                started_context = Some((context.clone(), *max_output_tokens));
                phase = GenericCheckpointPhase::ModelAttemptOpen {
                    boundary: boundary.clone(),
                    round: *round,
                    request_id: request_id.clone(),
                    request_digest: request_digest.clone(),
                };
                last_retry_number = 0;
            }
            GenericCheckpointEvent::ModelAttemptObserved {
                round,
                request_id,
                observation,
            } => {
                let GenericCheckpointPhase::ModelAttemptOpen {
                    boundary,
                    round: open_round,
                    request_id: open_request_id,
                    request_digest,
                } = &phase
                else {
                    return Err(GenericCheckpointError::InvalidData(
                        "model observation did not close an open attempt".to_owned(),
                    ));
                };
                if round != open_round || request_id != open_request_id {
                    return Err(GenericCheckpointError::InvalidData(
                        "model observation identity does not match its open attempt".to_owned(),
                    ));
                }
                observed_prefix = started_context.as_ref().and_then(|(context, cap)| {
                    context.observed_prefix(run_id, request_id, observation, *cap)
                });
                if let Some(recovery) = &mut context_recovery {
                    recovery.generation_observed();
                }
                phase = GenericCheckpointPhase::ModelAttemptObserved {
                    boundary: boundary.clone(),
                    round: *round,
                    request_id: request_id.clone(),
                    request_digest: request_digest.clone(),
                    observation: observation.clone(),
                };
            }
            GenericCheckpointEvent::DraftReviewStarted {
                round,
                review_of,
                request_id,
                ..
            } => {
                // Control records may interleave without changing the model
                // phase. Only the last completed draft can be reviewed.
                if !matches!(&phase, GenericCheckpointPhase::ModelAttemptObserved {
                    round: prior, request_id: candidate, observation, ..
                } if prior.checked_add(1) == Some(*round)
                    && candidate == review_of
                    && observation.finish_reason == ModelFinishReason::Stop
                    && !observation.response.trim().is_empty()
                    && observation.tool_calls.is_empty())
                    || !started_context
                        .as_ref()
                        .is_some_and(|(context, _)| context.has_legacy_review_evidence())
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "draft review requires the preceding text answer and a negative or ambiguous test report"
                            .to_owned(),
                    ));
                }
                review_allowed = false;
                review_steered = false;
                phase = GenericCheckpointPhase::DraftReview {
                    round: *round,
                    request_id: request_id.clone(),
                    observed: false,
                };
            }
            GenericCheckpointEvent::DraftReviewObserved {
                round,
                request_id,
                allowed,
                ..
            } => {
                if !matches!(&phase, GenericCheckpointPhase::DraftReview {
                    round: open_round, request_id: open_id, observed: false
                } if open_round == round && open_id == request_id)
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "review decision does not match an open draft review".to_owned(),
                    ));
                }
                review_allowed = *allowed;
                phase = GenericCheckpointPhase::DraftReview {
                    round: *round,
                    request_id: request_id.clone(),
                    observed: true,
                };
            }
            GenericCheckpointEvent::WorkflowAttemptStarted {
                round,
                request_id,
                call_id,
                arguments_digest,
            } => {
                let GenericCheckpointPhase::ModelAttemptObserved {
                    boundary,
                    round: observed_round,
                    request_id: observed_request_id,
                    request_digest,
                    observation,
                } = &phase
                else {
                    return Err(GenericCheckpointError::InvalidData(
                        "workflow attempt did not begin from an observed model call".to_owned(),
                    ));
                };
                let matching_call = observation.tool_calls.iter().find(|call| {
                    call.call_id == *call_id
                        && call.name == "orchestral_workflow"
                        && call.ended
                        && Digest::sha256(call.arguments.as_bytes()) == *arguments_digest
                });
                if round != observed_round
                    || request_id != observed_request_id
                    || matching_call.is_none()
                {
                    return Err(GenericCheckpointError::InvalidData(
                        "workflow attempt identity does not match its observed model call"
                            .to_owned(),
                    ));
                }
                phase = GenericCheckpointPhase::WorkflowAttemptOpen {
                    boundary: boundary.clone(),
                    round: *round,
                    request_id: request_id.clone(),
                    request_digest: request_digest.clone(),
                    observation: observation.clone(),
                    call_id: call_id.clone(),
                    arguments_digest: arguments_digest.clone(),
                };
            }
            GenericCheckpointEvent::CommandCommitted {
                command,
                outcome,
                approval_capability,
            } => {
                if let Some(existing) = commands.get(&command.command_id) {
                    if existing.command != *command
                        || existing.outcome != *outcome
                        || existing.approval_capability != *approval_capability
                    {
                        return Err(GenericCheckpointError::InvalidData(
                            "command identity was reused with different checkpoint content"
                                .to_owned(),
                        ));
                    }
                    return Err(GenericCheckpointError::InvalidData(
                        "stored Generic checkpoint contains a duplicate command".to_owned(),
                    ));
                }
                commands.insert(
                    command.command_id.clone(),
                    CommandCheckpoint {
                        command: command.clone(),
                        outcome: outcome.clone(),
                        approval_capability: approval_capability.clone(),
                    },
                );
            }
            GenericCheckpointEvent::ProviderEventsCommitted { events } => {
                for event in events {
                    if let GenericCheckpointPhase::DraftReview { observed, .. } = &phase {
                        match &event.payload {
                            AgentEvent::InputCommitted { content } if *observed => {
                                let accepted = event
                                    .causation_id
                                    .as_ref()
                                    .and_then(|id| commands.get(id))
                                    .filter(|c| c.outcome == ProviderCommandOutcome::Accepted)
                                    .map(|c| &c.command.payload);
                                if !matches!(accepted, Some(AgentCommand::Steer { content: input }) if input == content)
                                {
                                    return Err(GenericCheckpointError::InvalidData(
                                        "draft review requires an accepted Steer before continuing"
                                            .to_owned(),
                                    ));
                                }
                                review_steered = true;
                            }
                            AgentEvent::OutputCommitted { .. }
                            | AgentEvent::DeliveryCommitted { .. }
                                if !review_allowed || review_steered =>
                            {
                                return Err(GenericCheckpointError::InvalidData(
                                    "draft review does not authorize this output".to_owned(),
                                ));
                            }
                            _ => {}
                        }
                    }
                    let digest = event.computed_digest().map_err(invalid_data)?;
                    if let Some(existing) = provider_event_digests.get(&event.event_id) {
                        if existing != &digest {
                            return Err(GenericCheckpointError::InvalidData(
                                "Provider event identity was reused with different content"
                                    .to_owned(),
                            ));
                        }
                        return Err(GenericCheckpointError::InvalidData(
                            "stored Generic checkpoint contains a duplicate Provider event"
                                .to_owned(),
                        ));
                    }
                    provider_event_digests.insert(event.event_id.clone(), digest);
                    provider_events.push(event.clone());
                    if is_terminal_event(&event.payload) {
                        phase = GenericCheckpointPhase::Terminal;
                    }
                }
            }
        }
    }

    Ok(GenericAgentCheckpointProjection {
        phase,
        provider_events,
        commands,
        last_checkpoint_seq: run.last_checkpoint_seq(),
        observed_prefix,
        context_recovery,
    })
}

fn is_terminal_event(event: &AgentEvent) -> bool {
    matches!(
        event,
        AgentEvent::DeliveryCommitted { .. }
            | AgentEvent::RunIncomplete { .. }
            | AgentEvent::RunFailed { .. }
            | AgentEvent::RunCancelled { .. }
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateGenericRunOutcome {
    Created,
    ExactExisting,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendGenericCheckpointOutcome {
    Appended,
    ExactDuplicate,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum GenericCheckpointError {
    #[error("Generic Agent checkpoint storage is unavailable: {0}")]
    Unavailable(String),
    #[error("Generic Agent checkpoint Run does not exist: {0}")]
    RunNotFound(RunId),
    #[error("Generic Agent checkpoint Run conflicts with durable state: {0}")]
    RunConflict(RunId),
    #[error(
        "Generic Agent checkpoint sequence conflict for {run_id}: expected previous {expected_previous}, durable previous {actual_previous}"
    )]
    SequenceConflict {
        run_id: RunId,
        expected_previous: u64,
        actual_previous: u64,
    },
    #[error("Generic Agent checkpoint event identity conflict: {0}")]
    EventConflict(GenericCheckpointEventId),
    #[error("Generic Agent checkpoint data is invalid: {0}")]
    InvalidData(String),
}

/// Synchronous metadata WAL used on the Generic Agent's existing commit
/// critical sections. Implementations must keep records small and must not do
/// heavyweight parsing, embedding, or remote work in this call path.
pub trait GenericAgentCheckpointStore: Send + Sync {
    fn load_run(
        &self,
        run_id: &RunId,
    ) -> Result<Option<StoredGenericAgentRun>, GenericCheckpointError>;

    fn create_run(
        &self,
        registration: GenericAgentRunRegistration,
    ) -> Result<CreateGenericRunOutcome, GenericCheckpointError>;

    fn append(
        &self,
        run_id: &RunId,
        expected_previous: u64,
        draft: GenericCheckpointDraft,
    ) -> Result<AppendGenericCheckpointOutcome, GenericCheckpointError>;
}

#[derive(Default)]
pub struct InMemoryGenericAgentCheckpointStore {
    runs: RwLock<BTreeMap<RunId, StoredGenericAgentRun>>,
}

impl GenericAgentCheckpointStore for InMemoryGenericAgentCheckpointStore {
    fn load_run(
        &self,
        run_id: &RunId,
    ) -> Result<Option<StoredGenericAgentRun>, GenericCheckpointError> {
        let run = self
            .runs
            .read()
            .map_err(|_| GenericCheckpointError::Unavailable("reader lock poisoned".to_owned()))?
            .get(run_id)
            .cloned();
        if let Some(run) = &run {
            run.validate()?;
        }
        Ok(run)
    }

    fn create_run(
        &self,
        registration: GenericAgentRunRegistration,
    ) -> Result<CreateGenericRunOutcome, GenericCheckpointError> {
        registration.validate()?;
        let run_id = registration.run_id().clone();
        let mut runs = self
            .runs
            .write()
            .map_err(|_| GenericCheckpointError::Unavailable("writer lock poisoned".to_owned()))?;
        if let Some(existing) = runs.get(&run_id) {
            return if existing.registration == registration {
                Ok(CreateGenericRunOutcome::ExactExisting)
            } else {
                Err(GenericCheckpointError::RunConflict(run_id))
            };
        }
        runs.insert(
            run_id,
            StoredGenericAgentRun {
                registration,
                records: Vec::new(),
            },
        );
        Ok(CreateGenericRunOutcome::Created)
    }

    fn append(
        &self,
        run_id: &RunId,
        expected_previous: u64,
        draft: GenericCheckpointDraft,
    ) -> Result<AppendGenericCheckpointOutcome, GenericCheckpointError> {
        draft.validate()?;
        if draft.run_id != *run_id {
            return Err(GenericCheckpointError::InvalidData(
                "checkpoint append crossed a Run boundary".to_owned(),
            ));
        }
        let draft_digest = draft.digest()?;
        let mut runs = self
            .runs
            .write()
            .map_err(|_| GenericCheckpointError::Unavailable("writer lock poisoned".to_owned()))?;
        let run = runs
            .get_mut(run_id)
            .ok_or_else(|| GenericCheckpointError::RunNotFound(run_id.clone()))?;
        if let Some(existing) = run
            .records
            .iter()
            .find(|record| record.event_id == draft.event_id)
        {
            return if existing.draft_digest == draft_digest {
                Ok(AppendGenericCheckpointOutcome::ExactDuplicate)
            } else {
                Err(GenericCheckpointError::EventConflict(draft.event_id))
            };
        }
        let actual_previous = run.last_checkpoint_seq();
        if actual_previous != expected_previous {
            return Err(GenericCheckpointError::SequenceConflict {
                run_id: run_id.clone(),
                expected_previous,
                actual_previous,
            });
        }
        let record = GenericCheckpointRecord::seal(draft, actual_previous + 1)?;
        let mut candidate = run.clone();
        candidate.records.push(record.clone());
        candidate.validate()?;
        run.records.push(record);
        Ok(AppendGenericCheckpointOutcome::Appended)
    }
}

fn canonical_digest(value: &impl Serialize) -> Result<Digest, GenericCheckpointError> {
    serde_jcs::to_vec(value)
        .map(Digest::sha256)
        .map_err(|error| GenericCheckpointError::InvalidData(error.to_string()))
}

fn invalid_data(error: impl fmt::Display) -> GenericCheckpointError {
    GenericCheckpointError::InvalidData(error.to_string())
}

#[cfg(test)]
mod tests {
    use orchestral_core::agent_protocol::wire::{
        AgentDescriptor, AgentDescriptorEnvelope, AgentId, AgentProviderId, AgentRunEnvelope,
        AgentSessionId, Content, ProviderBindingRef,
    };
    use orchestral_core::agent_protocol::AGENT_PROTOCOL_V1;

    use super::*;

    fn registration() -> GenericAgentRunRegistration {
        let descriptor = AgentDescriptorEnvelope::seal(AgentDescriptor {
            provider_id: AgentProviderId::new("test/generic"),
            agent_id: AgentId::new("generic-v1"),
            supported_protocol_versions: vec![AGENT_PROTOCOL_V1],
            accepted_content_types: BTreeSet::from(["text/plain".to_owned()]),
            capabilities: Default::default(),
            extensions: Default::default(),
        })
        .unwrap();
        let run = AgentRunEnvelope::new(
            AGENT_PROTOCOL_V1,
            AgentSessionId::new("session-1"),
            RunId::new("run-1"),
            vec![Content::text("hello")],
        )
        .unwrap();
        let request =
            AgentStartRequest::new(run, ProviderBindingRef::new("binding-1"), &descriptor).unwrap();
        GenericAgentRunRegistration {
            execution: AgentExecutionRef::for_start(&request, &descriptor).unwrap(),
            request,
            admission: AgentAdmission::default(),
            config_digest: Digest::sha256("config-v1"),
        }
    }

    fn boundary(run_id: &RunId, next_model_round: u64) -> GenericCheckpointDraft {
        GenericCheckpointDraft {
            event_id: GenericCheckpointEventId::new(format!("boundary-{next_model_round}")),
            run_id: run_id.clone(),
            payload: GenericCheckpointEvent::LoopBoundaryCommitted {
                next_model_round,
                usage: ModelUsage::default(),
                tool_call_count: 0,
                last_response: String::new(),
                supporting_event_ids: Vec::new(),
            },
        }
    }

    #[test]
    fn trace_without_pending_exits_keeps_the_legacy_shape_and_rejects_zero_ids() {
        let mut trace = context_trace();
        let legacy = serde_json::to_value(&trace).unwrap();
        assert!(legacy.get("pending_exit_ids").is_none());
        assert_eq!(
            serde_json::from_value::<GenericModelContextTrace>(legacy).unwrap(),
            trace
        );
        trace.validate().unwrap();
        trace.pending_exit_ids.insert(0);
        assert!(trace.validate().is_err());
    }

    fn context_trace() -> GenericModelContextTrace {
        GenericModelContextTrace {
            pending_exit_ids: Default::default(),
            check_snapshots: Default::default(),
            empty_test_reports: Default::default(),
            stale_test_reports: Default::default(),
            failed_test_reports: Default::default(),
            ambiguous_test_reports: Default::default(),
            reserve_review_step: false,
            stale_test_commands: Default::default(),
            failed_test_commands: Default::default(),
            incomplete_test_commands: Default::default(),
            fresh_test_commands: Default::default(),
            test_selections: Default::default(),
            incomplete_test_selections: Default::default(),
            through_session_seq: 1,
            included_ranges: vec![SessionSourceRange {
                first_session_seq: 1,
                last_session_seq: 1,
            }],
            deferred_ranges: Vec::new(),
            config_digest: Digest::sha256("config-v1"),
            history_limit: 128,
            used_input_tokens: 10,
            context_estimate: None,
            planning: None,
            input_budget_tokens: 100,
        }
    }

    #[test]
    fn checkpoint_append_validates_only_new_records_and_replays_all_transitions() {
        let registration = registration();
        let run_id = registration.run_id().clone();
        let mut run = StoredGenericAgentRun {
            registration,
            records: vec![GenericCheckpointRecord::seal(boundary(&run_id, 1), 1).unwrap()],
        };
        let mut cache = GenericCheckpointValidationCache::default();
        cache.validate(&run).unwrap();
        let attempt = GenericCheckpointDraft {
            event_id: GenericCheckpointEventId::new("attempt"),
            run_id: run_id.clone(),
            payload: GenericCheckpointEvent::ModelAttemptStarted {
                round: 1,
                request_id: ModelRequestId::new("request"),
                request_digest: Digest::sha256("request"),
                max_output_tokens: None,
                context: context_trace(),
            },
        };
        run.records
            .push(GenericCheckpointRecord::seal(attempt, 2).unwrap());
        RECORD_DIGESTS.with(|count| count.set(0));
        let bounded = cache.validate_without_growth(&run).unwrap();
        assert_eq!(RECORD_DIGESTS.with(|count| count.get()), 1);
        assert_eq!(cache.records.len(), 1);
        RECORD_DIGESTS.with(|count| count.set(0));
        let projection = cache.validate(&run).unwrap();
        assert_eq!(projection, bounded);
        assert_eq!(RECORD_DIGESTS.with(|count| count.get()), 1);
        assert_eq!(projection, run.validate().unwrap());

        let mut altered = run.clone();
        if let GenericCheckpointEvent::LoopBoundaryCommitted { last_response, .. } =
            &mut altered.records[0].payload
        {
            last_response.push_str("changed");
        }
        assert!(cache.validate_without_growth(&altered).is_err());
        assert!(cache.validate(&altered).is_err());
        assert!(cache.validate(&altered).is_err());
        let mut stale = boundary(&run_id, 1);
        stale.event_id = GenericCheckpointEventId::new("stale");
        run.records
            .push(GenericCheckpointRecord::seal(stale, 3).unwrap());
        assert!(cache.validate(&run).is_err());
        assert!(run.validate().is_err());
    }

    #[test]
    fn model_context_trace_rejects_overlapping_or_over_budget_provenance() {
        let mut trace = context_trace();
        trace.deferred_ranges = trace.included_ranges.clone();
        assert!(trace.validate().is_err());

        let mut trace = context_trace();
        trace.used_input_tokens = trace.input_budget_tokens + 1;
        assert!(trace.validate().is_err());
    }

    #[test]
    fn model_context_trace_keeps_legacy_bounds_and_explicit_estimates_distinct() {
        use orchestral_core::model_protocol::{ModelContextEstimate, ModelTokenAccounting};
        let legacy = context_trace();
        let serialized = serde_json::to_value(&legacy).unwrap();
        assert!(serialized.get("context_estimate").is_none());
        assert!(serialized.get("planning").is_none());
        let restored: GenericModelContextTrace =
            serde_json::from_value(serialized.clone()).unwrap();
        assert_eq!(
            serde_jcs::to_vec(&restored).unwrap(),
            serde_jcs::to_vec(&serialized).unwrap()
        );
        restored.validate().unwrap();
        assert_eq!(restored, legacy);

        let mut trace = legacy;
        trace.used_input_tokens = 900;
        trace.context_estimate = Some(ModelContextEstimate {
            tokens: 80,
            accounting: ModelTokenAccounting::Estimated,
        });
        trace.validate().unwrap();
        let restored: GenericModelContextTrace =
            serde_json::from_slice(&serde_json::to_vec(&trace).unwrap()).unwrap();
        assert_eq!(restored, trace);
        for (tokens, accounting) in [
            (101, ModelTokenAccounting::Estimated),
            (901, ModelTokenAccounting::Estimated),
            (80, ModelTokenAccounting::Exact),
            (80, ModelTokenAccounting::ConservativeUpperBound),
        ] {
            trace.context_estimate = Some(ModelContextEstimate { tokens, accounting });
            assert!(trace.validate().is_err());
        }
        trace.context_estimate = None;
        assert!(trace.validate().is_err());
    }

    #[test]
    fn notice_increment_cannot_exceed_the_entire_planned_input() {
        use crate::session_context::observed_prefix::ContextInputSignature;
        use orchestral_core::model_protocol::{ModelContextEstimate, ModelTokenAccounting};
        let mut trace = context_trace();
        trace.context_estimate = Some(ModelContextEstimate {
            tokens: 3,
            accounting: ModelTokenAccounting::Estimated,
        });
        for (base, valid) in [
            (None, true),
            (Some(7), true),
            (Some(4), false),
            (Some(9), false),
        ] {
            trace.planning = Some(ContextPlanningTrace {
                input: ContextInputSignature {
                    messages_len: 2,
                    messages_digest: Digest::sha256("messages"),
                    tools_digest: Digest::sha256("tools"),
                    raw_estimate_tokens: 8,
                    before_notice_tokens: base,
                },
                anchor: None,
            });
            assert_eq!(trace.validate().is_ok(), valid);
        }
    }

    #[test]
    fn observed_prefix_requires_positive_complete_in_bound_input_usage() {
        use crate::session_context::observed_prefix::ContextInputSignature;
        use orchestral_core::model_protocol::{ModelContextEstimate, ModelTokenAccounting};
        let mut trace = context_trace();
        trace.context_estimate = Some(ModelContextEstimate {
            tokens: 8,
            accounting: ModelTokenAccounting::Estimated,
        });
        trace.planning = Some(ContextPlanningTrace {
            input: ContextInputSignature {
                messages_len: 2,
                messages_digest: Digest::sha256("messages"),
                tools_digest: Digest::sha256("tools"),
                raw_estimate_tokens: 8,
                before_notice_tokens: None,
            },
            anchor: None,
        });
        let observation = GenericModelObservation {
            finish_reason: ModelFinishReason::Stop,
            response: "complete".to_owned(),
            continuation: Default::default(),
            tool_calls: Vec::new(),
            usage: Some(ModelUsage {
                input_tokens: Some(5),
                output_tokens: Some(2),
            }),
        };
        let derive = |observation: &GenericModelObservation| {
            trace.observed_prefix(
                &RunId::new("run"),
                &ModelRequestId::new("request"),
                observation,
                Some(4),
            )
        };
        assert_eq!(derive(&observation).unwrap().observed_input_tokens, 5);
        for reason in [
            ModelFinishReason::Length,
            ModelFinishReason::Cancelled,
            ModelFinishReason::ContentFilter,
            ModelFinishReason::Other,
        ] {
            let mut rejected = observation.clone();
            rejected.finish_reason = reason;
            assert!(derive(&rejected).is_none());
        }
        for input in [None, Some(0), Some(11)] {
            let mut rejected = observation.clone();
            rejected.usage.as_mut().unwrap().input_tokens = input;
            assert!(derive(&rejected).is_none());
        }
        let mut rejected = observation.clone();
        rejected.usage = None;
        assert!(derive(&rejected).is_none());
        let mut rejected = observation.clone();
        rejected.usage.as_mut().unwrap().output_tokens = Some(5);
        assert!(derive(&rejected).is_none());
        let mut rejected = observation;
        rejected.tool_calls.push(GenericObservedToolCall {
            call_id: ModelToolCallId::new("half-call"),
            name: "inspect".to_owned(),
            arguments: "{}".to_owned(),
            extensions: Default::default(),
            ended: false,
        });
        assert!(derive(&rejected).is_none());
    }

    #[test]
    fn draft_review_requires_the_matching_text_only_stop_and_report() {
        use serde_json::json;
        // Re-seal each changed payload so a digest mismatch cannot satisfy
        // the semantic checks.
        for (field, value) in [
            ("/1/context/empty_test_reports", json!([])),
            ("/2/observation/response", json!("")),
            ("/2/observation/finish_reason", json!("length")),
            (
                "/2/observation/tool_calls",
                json!([{
                    "call_id": "call", "name": "exec_command", "ended": true
                }]),
            ),
            ("/3/review_of", json!("another-draft")),
            ("/3/request_id", json!("draft")),
            ("/3/round", json!(3)),
            ("/3/max_output_tokens", json!(0)),
            ("/3/projected_input_tokens", json!(0)),
            ("/4/round", json!(3)),
            ("/4/request_id", json!("another-review")),
        ] {
            let mut data = serde_json::to_value(review_events()).unwrap();
            *data.pointer_mut(field).unwrap() = value;
            let events: Vec<GenericCheckpointEvent> = serde_json::from_value(data).unwrap();
            assert!(review_phase(&events).is_err(), "{field}");
        }
    }

    #[test]
    fn ambiguous_lists_require_a_distinct_local_receipt_for_review() {
        for (id, keep_empty, valid) in [
            ("list", false, true),
            ("", false, false),
            ("poll", true, false),
        ] {
            let mut events = review_events();
            let GenericCheckpointEvent::ModelAttemptStarted { context, .. } = &mut events[1] else {
                unreachable!()
            };
            if !keep_empty {
                context.empty_test_reports.clear();
            }
            context
                .ambiguous_test_reports
                .insert(ModelToolCallId::new(id));
            let stored = serde_json::to_vec(&events).unwrap();
            let recovered: Vec<GenericCheckpointEvent> = serde_json::from_slice(&stored).unwrap();
            assert_eq!(review_phase(&recovered).is_ok(), valid);
        }
    }

    #[test]
    fn mixed_repair_reservation_requires_local_failure_and_separate_current_result() {
        let mut context = context_trace();
        context.reserve_review_step = true;
        let failed = Digest::sha256("failed");
        context.failed_test_commands.insert(failed.clone());
        context.fresh_test_commands.insert(Digest::sha256("passed"));
        assert!(context.validate().is_err());
        context
            .failed_test_reports
            .insert(ModelToolCallId::new("local"));
        context.validate().unwrap();
        let saved = serde_json::to_vec(&context).unwrap();
        let restored: GenericModelContextTrace = serde_json::from_slice(&saved).unwrap();
        restored.validate().unwrap();
        assert_eq!(context, restored);
        context.fresh_test_commands.clear();
        assert!(context.validate().is_err());
        context.fresh_test_commands.insert(failed);
        assert!(context.validate().is_err());
        context.failed_test_commands.clear();
        assert!(context.validate().is_err());
    }

    #[test]
    fn review_reservations_need_local_receipts_and_survive_serialization() {
        let mut context = context_trace();
        context.reserve_review_step = true;
        assert!(context.validate().is_err());
        context
            .failed_test_commands
            .insert(Digest::sha256("retryable"));
        assert!(context.validate().is_err());
        context
            .empty_test_reports
            .insert(ModelToolCallId::new("empty"));
        context.validate().unwrap();
        context
            .ambiguous_test_reports
            .insert(ModelToolCallId::new("empty"));
        assert!(context.validate().is_err());
        context.ambiguous_test_reports.clear();
        context.empty_test_reports.clear();
        context
            .ambiguous_test_reports
            .insert(ModelToolCallId::new("mixed"));
        context.validate().unwrap();
        let saved = serde_json::to_vec(&context).unwrap();
        assert_eq!(
            serde_json::from_slice::<GenericModelContextTrace>(&saved).unwrap(),
            context
        );
    }

    #[test]
    fn prior_stale_review_requires_valid_command_identities() {
        for (key, valid) in [
            (Digest::sha256("command"), true),
            (Digest::new("call-id"), false),
        ] {
            let mut events = review_events();
            let GenericCheckpointEvent::ModelAttemptStarted { context, .. } = &mut events[1] else {
                unreachable!()
            };
            context.empty_test_reports.clear();
            context.stale_test_commands.insert(key.clone());
            assert_eq!(review_phase(&events).is_ok(), valid);
            let GenericCheckpointEvent::ModelAttemptStarted { context, .. } = &mut events[1] else {
                unreachable!()
            };
            context.stale_test_commands.clear();
            context.failed_test_commands.insert(key.clone());
            assert_eq!(review_phase(&events).is_ok(), valid);
            let GenericCheckpointEvent::ModelAttemptStarted { context, .. } = &mut events[1] else {
                unreachable!()
            };
            context.failed_test_commands.clear();
            context.incomplete_test_commands.insert(key);
            assert_eq!(review_phase(&events).is_ok(), valid);
        }
    }

    #[test]
    fn unresolved_selection_unions_do_not_drop_cases_at_the_checkpoint_bound() {
        use GenericTestSelection::{Cases, Exact, ReviewRequired};
        let bounded = Cases(
            (0..GenericTestSelection::MAX_CASES)
                .map(|n| Digest::sha256(n.to_string()))
                .collect(),
        );
        let mut selection = bounded.clone();
        selection.require_also(Cases(BTreeSet::from([Digest::sha256("0")])));
        assert_eq!(selection, bounded);
        selection.require_also(Cases(BTreeSet::from([Digest::sha256("new")])));
        assert_eq!(selection, ReviewRequired);
        assert!(selection.valid());
        let json = serde_json::to_string(&selection).unwrap();
        assert_eq!(
            serde_json::from_str::<GenericTestSelection>(&json).unwrap(),
            selection
        );
        let exact = Exact(Digest::sha256("large"));
        for other in [bounded, Exact(Digest::sha256("different")), ReviewRequired] {
            let mut current = exact.clone();
            current.require_also(other);
            assert_eq!(current, ReviewRequired);
            current.require_also(exact.clone());
            assert_eq!(current, ReviewRequired);
        }
    }

    #[test]
    fn named_selections_must_be_bounded_and_attached_to_known_commands() {
        use GenericTestSelection::{Cases, Exact};
        let mut events = review_events();
        let GenericCheckpointEvent::ModelAttemptStarted { context, .. } = &mut events[1] else {
            unreachable!()
        };
        let key = Digest::sha256("command");
        context
            .test_selections
            .insert(key.clone(), Exact(Digest::sha256("suite")));
        assert!(context.validate().is_err());
        context.fresh_test_commands.insert(key.clone());
        assert!(context.validate().is_ok());
        let json = serde_json::to_value(&context).unwrap();
        assert_eq!(
            serde_json::from_value::<GenericModelContextTrace>(json).unwrap(),
            *context
        );
        for invalid in [
            Exact(Digest::new("invalid")),
            Cases(BTreeSet::new()),
            Cases(BTreeSet::from([Digest::new("invalid")])),
            Cases(
                (0..=GenericTestSelection::MAX_CASES)
                    .map(|n| Digest::sha256(n.to_string()))
                    .collect(),
            ),
        ] {
            context.test_selections.insert(key.clone(), invalid);
            assert!(context.validate().is_err());
        }
    }

    #[test]
    fn incomplete_test_selection_requires_a_scoped_command_and_bounded_identities() {
        let mut context = context_trace();
        let key = Digest::sha256("command");
        let mut wire = serde_json::to_value(&context).unwrap();
        assert!(wire.get("incomplete_test_selections").is_none());
        assert_eq!(
            serde_json::from_value::<GenericModelContextTrace>(wire).unwrap(),
            context
        );
        context.incomplete_test_selections.insert(
            key.clone(),
            GenericTestSelection::Cases(BTreeSet::from([Digest::sha256("case")])),
        );
        assert!(context.validate().is_err());
        context.incomplete_test_commands.insert(key.clone());
        assert!(context.validate().is_ok());
        wire = serde_json::to_value(&context).unwrap();
        assert_eq!(
            serde_json::from_value::<GenericModelContextTrace>(wire).unwrap(),
            context
        );
        context
            .incomplete_test_selections
            .insert(key, GenericTestSelection::Cases(BTreeSet::new()));
        assert!(context.validate().is_err());
    }

    #[test]
    fn fresh_test_identity_cannot_trigger_review_or_mask_a_negative_receipt() {
        let mut events = review_events();
        let GenericCheckpointEvent::ModelAttemptStarted { context, .. } = &mut events[1] else {
            unreachable!()
        };
        context.empty_test_reports.clear();
        let key = Digest::sha256("test");
        context.fresh_test_commands.insert(key.clone());
        assert!(context.validate().is_ok());
        let mut invalid = context.clone();
        invalid.fresh_test_commands.insert(Digest::new("call"));
        assert!(invalid.validate().is_err());
        let mut failed = context.clone();
        failed.failed_test_commands.insert(key.clone());
        assert!(failed.validate().is_err());
        let mut incomplete = context.clone();
        incomplete.incomplete_test_commands.insert(key.clone());
        assert!(incomplete.validate().is_err());
        let mut stale = context.clone();
        stale.stale_test_commands.insert(key);
        assert!(stale.validate().is_err());
        assert!(review_phase(&events).is_err());
    }

    #[test]
    fn failed_test_review_requires_a_distinct_nonempty_receipt() {
        for (id, empty, stale, ok) in [
            ("failed", false, false, true),
            ("", false, false, false),
            ("poll", true, false, false),
            ("failed", false, true, false),
            ("failed", true, false, true),
        ] {
            let mut events = review_events();
            let GenericCheckpointEvent::ModelAttemptStarted { context, .. } = &mut events[1] else {
                unreachable!()
            };
            if !empty {
                context.empty_test_reports.clear();
            }
            if stale {
                context
                    .stale_test_reports
                    .insert(ModelToolCallId::new("failed"));
            }
            context.failed_test_reports.insert(ModelToolCallId::new(id));
            assert_eq!(review_phase(&events).is_ok(), ok);
        }
    }

    #[test]
    fn stale_test_review_requires_distinct_nonempty_call_ids() {
        let mut events = review_events();
        let update = |events: &mut [GenericCheckpointEvent], empty: bool, stale: &str| {
            let GenericCheckpointEvent::ModelAttemptStarted { context, .. } = &mut events[1] else {
                unreachable!()
            };
            if !empty {
                context.empty_test_reports.clear();
            }
            context.stale_test_reports = BTreeSet::from([ModelToolCallId::new(stale)]);
        };
        update(&mut events, true, "poll");
        assert!(review_phase(&events).is_err());
        update(&mut events, true, "earlier");
        assert!(review_phase(&events).is_ok());
        update(&mut events, false, "earlier");
        assert!(review_phase(&events).is_ok());
        update(&mut events, false, "");
        assert!(review_phase(&events).is_err());
    }

    fn review_events() -> Vec<GenericCheckpointEvent> {
        let mut context = context_trace();
        context
            .empty_test_reports
            .insert(ModelToolCallId::new("poll"));
        vec![
            boundary(registration().run_id(), 1).payload,
            GenericCheckpointEvent::ModelAttemptStarted {
                round: 1,
                request_id: ModelRequestId::new("draft"),
                request_digest: Digest::sha256("draft"),
                max_output_tokens: None,
                context,
            },
            GenericCheckpointEvent::ModelAttemptObserved {
                round: 1,
                request_id: ModelRequestId::new("draft"),
                observation: GenericModelObservation {
                    finish_reason: ModelFinishReason::Stop,
                    response: "No tests ran.".into(),
                    continuation: Default::default(),
                    usage: None,
                    tool_calls: Vec::new(),
                },
            },
            GenericCheckpointEvent::DraftReviewStarted {
                round: 2,
                review_of: ModelRequestId::new("draft"),
                request_id: ModelRequestId::new("review"),
                request_digest: Digest::sha256("review"),
                projected_input_tokens: 80,
                max_output_tokens: 16,
            },
            GenericCheckpointEvent::DraftReviewObserved {
                round: 2,
                request_id: ModelRequestId::new("review"),
                allowed: false,
                usage: Some(ModelUsage {
                    input_tokens: Some(50),
                    output_tokens: Some(3),
                }),
            },
        ]
    }

    fn review_phase(
        events: &[GenericCheckpointEvent],
    ) -> Result<GenericCheckpointPhase, GenericCheckpointError> {
        let mut run = StoredGenericAgentRun {
            registration: registration(),
            records: vec![],
        };
        for (i, payload) in events.iter().enumerate() {
            run.records.push(GenericCheckpointRecord::seal(
                GenericCheckpointDraft {
                    event_id: GenericCheckpointEventId::new(format!("event-{i}")),
                    run_id: run.registration.run_id().clone(),
                    payload: payload.clone(),
                },
                i as u64 + 1,
            )?);
        }
        let restored: StoredGenericAgentRun =
            serde_json::from_slice(&serde_json::to_vec(&run).unwrap()).unwrap();
        assert_eq!(restored, run);
        Ok(restored.validate()?.phase)
    }

    fn review_event(id: &str, payload: AgentEvent) -> GenericCheckpointEvent {
        GenericCheckpointEvent::ProviderEventsCommitted {
            events: vec![AgentEventDraft {
                event_id: AgentEventId::new(id),
                run_id: registration().run_id().clone(),
                causation_id: matches!(payload, AgentEvent::InputCommitted { .. })
                    .then(|| CommandId::new(id)),
                source_fingerprint: None,
                payload,
            }],
        }
    }

    #[test]
    fn draft_review_is_single_use_and_stops_without_dispatch_or_publication() {
        use orchestral_core::agent_protocol::wire::{IncompleteReason, OutputId};
        use orchestral_core::model_protocol::{ModelError, ModelErrorCode};
        let events = review_events();
        for observed in [false, true] {
            let mut prefix = events[..4 + usize::from(observed)].to_vec();
            assert_eq!(
                review_phase(&prefix).unwrap(),
                GenericCheckpointPhase::DraftReview {
                    round: 2,
                    request_id: ModelRequestId::new("review"),
                    observed,
                }
            );
            for illegal in [
                events[3].clone(),
                boundary(registration().run_id(), 3).payload,
                GenericCheckpointEvent::DraftReviewObserved {
                    round: 2,
                    request_id: ModelRequestId::new("other"),
                    allowed: true,
                    usage: None,
                },
                GenericCheckpointEvent::ModelRetryScheduled {
                    round: 2,
                    request_id: ModelRequestId::new("review"),
                    retry_number: 1,
                    delay_ms: 1,
                    observed_usage: None,
                    error: ModelError::new(ModelErrorCode::Unavailable, "busy")
                        .with_retryable(true),
                },
                GenericCheckpointEvent::WorkflowAttemptStarted {
                    round: 2,
                    request_id: ModelRequestId::new("review"),
                    call_id: ModelToolCallId::new("call"),
                    arguments_digest: Digest::sha256("{}"),
                },
                review_event(
                    "output",
                    AgentEvent::OutputCommitted {
                        output_id: OutputId::new("out"),
                        content: vec![Content::text("draft")],
                    },
                ),
            ] {
                prefix.push(illegal);
                assert!(review_phase(&prefix).is_err(), "{:?}", prefix.last());
                prefix.pop();
            }
            if observed {
                prefix.push(events[4].clone());
                assert!(review_phase(&prefix).is_err());
                prefix.pop();
            }
            prefix.push(review_event(
                "interrupted",
                AgentEvent::RunIncomplete {
                    reason: IncompleteReason::Interrupted {
                        reason: "restart".into(),
                    },
                    partial_delivery: None,
                },
            ));
            assert_eq!(
                review_phase(&prefix).unwrap(),
                GenericCheckpointPhase::Terminal
            );
        }
    }

    #[test]
    fn draft_review_can_continue_only_on_the_next_round_after_steer() {
        let mut events = review_events();
        if let GenericCheckpointEvent::DraftReviewObserved { allowed, .. } = &mut events[4] {
            *allowed = true;
        }
        let content = vec![Content::text("continue")];
        // Accepting a queued command does not change the model phase.
        events.insert(
            3,
            GenericCheckpointEvent::CommandCommitted {
                command: AgentCommandEnvelope::new(
                    CommandId::new("steer"),
                    registration().run_id().clone(),
                    None,
                    AgentCommand::Steer {
                        content: content.clone(),
                    },
                )
                .unwrap(),
                outcome: ProviderCommandOutcome::Accepted,
                approval_capability: None,
            },
        );
        events.push(review_event(
            "steer",
            AgentEvent::InputCommitted { content },
        ));
        events.push(boundary(registration().run_id(), 4).payload);
        assert!(review_phase(&events).is_err());
        events.pop();
        events.push(boundary(registration().run_id(), 3).payload);
        assert!(review_phase(&events).unwrap().is_stable());
        events.remove(3);
        assert!(review_phase(&events).is_err());
    }

    #[test]
    fn retry_checkpoints_must_match_an_open_attempt_and_advance_in_order() {
        use orchestral_core::model_protocol::{ModelError, ModelErrorCode};
        let store = InMemoryGenericAgentCheckpointStore::default();
        let registration = registration();
        let run_id = registration.run_id().clone();
        store.create_run(registration).unwrap();
        store.append(&run_id, 0, boundary(&run_id, 1)).unwrap();
        let retry = |number, request_id: &str| GenericCheckpointDraft {
            event_id: GenericCheckpointEventId::new(format!("retry-{number}-{request_id}")),
            run_id: run_id.clone(),
            payload: GenericCheckpointEvent::ModelRetryScheduled {
                round: 1,
                request_id: ModelRequestId::new(request_id),
                retry_number: number,
                delay_ms: 1,
                error: ModelError::new(ModelErrorCode::Unavailable, "temporary")
                    .with_retryable(true),
                observed_usage: None,
            },
        };
        // Omitting the new optional field preserves the serialized payload and
        // digest of checkpoints written before usage-only retries existed.
        let old_payload = serde_json::json!({
            "type": "model_retry_scheduled",
            "round": 1,
            "request_id": "model-1",
            "retry_number": 1,
            "delay_ms": 1,
            "error": {
                "code": "unavailable", "message": "temporary",
                "retryable": true, "details": null,
            },
        });
        let decoded: GenericCheckpointEvent = serde_json::from_value(old_payload.clone()).unwrap();
        assert_eq!(serde_json::to_value(&decoded).unwrap(), old_payload);
        assert_eq!(decoded, retry(1, "model-1").payload);
        assert!(store.append(&run_id, 1, retry(1, "model-1")).is_err());
        store
            .append(
                &run_id,
                1,
                GenericCheckpointDraft {
                    event_id: GenericCheckpointEventId::new("attempt-1"),
                    run_id: run_id.clone(),
                    payload: GenericCheckpointEvent::ModelAttemptStarted {
                        round: 1,
                        request_id: ModelRequestId::new("model-1"),
                        request_digest: Digest::sha256("request"),
                        max_output_tokens: None,
                        context: context_trace(),
                    },
                },
            )
            .unwrap();
        assert!(store.append(&run_id, 2, retry(2, "model-1")).is_err());
        assert!(store
            .append(&run_id, 2, retry(1, "different-model"))
            .is_err());
        store.append(&run_id, 2, retry(1, "model-1")).unwrap();
        assert!(matches!(
            store
                .load_run(&run_id)
                .unwrap()
                .unwrap()
                .validate()
                .unwrap()
                .phase,
            GenericCheckpointPhase::ModelAttemptOpen { .. }
        ));
        store
            .append(
                &run_id,
                3,
                GenericCheckpointDraft {
                    event_id: GenericCheckpointEventId::new("observed-1"),
                    run_id: run_id.clone(),
                    payload: GenericCheckpointEvent::ModelAttemptObserved {
                        round: 1,
                        request_id: ModelRequestId::new("model-1"),
                        observation: GenericModelObservation {
                            finish_reason: ModelFinishReason::Stop,
                            response: "done".to_owned(),
                            continuation: BTreeMap::new(),
                            usage: None,
                            tool_calls: vec![],
                        },
                    },
                },
            )
            .unwrap();
        assert!(store.append(&run_id, 4, retry(2, "model-1")).is_err());
    }

    #[test]
    fn stable_open_and_observed_model_boundaries_are_distinguishable_after_replay() {
        let store = InMemoryGenericAgentCheckpointStore::default();
        let registration = registration();
        let run_id = registration.run_id().clone();
        store.create_run(registration).unwrap();
        store.append(&run_id, 0, boundary(&run_id, 1)).unwrap();
        let stable = store.load_run(&run_id).unwrap().unwrap();
        assert!(stable.validate().unwrap().phase.is_stable());

        store
            .append(
                &run_id,
                1,
                GenericCheckpointDraft {
                    event_id: GenericCheckpointEventId::new("attempt-1"),
                    run_id: run_id.clone(),
                    payload: GenericCheckpointEvent::ModelAttemptStarted {
                        round: 1,
                        request_id: ModelRequestId::new("model-run-1-1"),
                        request_digest: Digest::sha256("request-1"),
                        max_output_tokens: None,
                        context: context_trace(),
                    },
                },
            )
            .unwrap();
        let uncertain = store.load_run(&run_id).unwrap().unwrap();
        assert!(matches!(
            uncertain.validate().unwrap().phase,
            GenericCheckpointPhase::ModelAttemptOpen { .. }
        ));

        store
            .append(
                &run_id,
                2,
                GenericCheckpointDraft {
                    event_id: GenericCheckpointEventId::new("observed-1"),
                    run_id: run_id.clone(),
                    payload: GenericCheckpointEvent::ModelAttemptObserved {
                        round: 1,
                        request_id: ModelRequestId::new("model-run-1-1"),
                        observation: GenericModelObservation {
                            finish_reason: ModelFinishReason::ToolCalls,
                            response: "calling a Tool".to_owned(),
                            continuation: BTreeMap::from([(
                                "fixture/native".to_owned(),
                                serde_json::json!({"opaque": "Ω\n"}),
                            )]),
                            usage: Some(ModelUsage {
                                input_tokens: Some(10),
                                output_tokens: Some(5),
                            }),
                            tool_calls: vec![GenericObservedToolCall {
                                call_id: ModelToolCallId::new("call-1"),
                                name: "echo".to_owned(),
                                arguments: r#"{"value":"hello"}"#.to_owned(),
                                extensions: Default::default(),
                                ended: true,
                            }],
                        },
                    },
                },
            )
            .unwrap();
        let observed = store.load_run(&run_id).unwrap().unwrap();
        let persisted = serde_json::to_vec(&observed).unwrap();
        let restored: StoredGenericAgentRun = serde_json::from_slice(&persisted).unwrap();
        let GenericCheckpointPhase::ModelAttemptObserved { observation, .. } =
            restored.validate().unwrap().phase
        else {
            panic!("restored terminal model observation");
        };
        assert_eq!(
            observation.continuation["fixture/native"],
            serde_json::json!({"opaque": "Ω\n"})
        );
        assert!(
            matches!(&observation.assistant_content()[1], ModelContent::Continuation { namespace, .. } if namespace == "fixture/native")
        );
        assert!(matches!(
            observed.validate().unwrap().phase,
            GenericCheckpointPhase::ModelAttemptObserved {
                round: 1,
                observation: GenericModelObservation { ref tool_calls, .. },
                ..
            } if tool_calls.len() == 1
        ));

        store.append(&run_id, 3, boundary(&run_id, 2)).unwrap();
        assert!(matches!(
            store
                .load_run(&run_id)
                .unwrap()
                .unwrap()
                .validate()
                .unwrap()
                .phase,
            GenericCheckpointPhase::Stable(GenericLoopBoundary {
                next_model_round: 2,
                ..
            })
        ));
    }

    #[test]
    fn invalid_transition_and_event_equivocation_never_advance_the_wal() {
        let store = InMemoryGenericAgentCheckpointStore::default();
        let registration = registration();
        let run_id = registration.run_id().clone();
        store.create_run(registration).unwrap();
        assert!(store.append(&run_id, 0, boundary(&run_id, 2)).is_err());
        assert_eq!(
            store
                .load_run(&run_id)
                .unwrap()
                .unwrap()
                .last_checkpoint_seq(),
            0
        );

        let original = boundary(&run_id, 1);
        store.append(&run_id, 0, original.clone()).unwrap();
        assert_eq!(
            store.append(&run_id, 1, original).unwrap(),
            AppendGenericCheckpointOutcome::ExactDuplicate
        );
        let mut conflict = boundary(&run_id, 2);
        conflict.event_id = GenericCheckpointEventId::new("boundary-1");
        assert!(matches!(
            store.append(&run_id, 1, conflict),
            Err(GenericCheckpointError::EventConflict(_))
        ));
        assert_eq!(
            store
                .load_run(&run_id)
                .unwrap()
                .unwrap()
                .last_checkpoint_seq(),
            1
        );
    }
}
