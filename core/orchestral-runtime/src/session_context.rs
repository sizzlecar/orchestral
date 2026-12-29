//! Replay-derived model context for the Generic Agent.

mod inspection_receipts;
mod live_source;
mod model_assisted;
pub(crate) use model_assisted::collect_summary_usage;
pub mod observed_prefix;
mod placement;
mod pressure;
mod process_summary;
mod repeated_reads;
pub(crate) use repeated_reads::ends_with_run_exchange;
mod soft_attempts;
mod summary_continuation;
mod summary_updates;
mod test_output;

pub use self::model_assisted::ModelAssistedSessionSummarizer;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use orchestral_core::agent_protocol::wire::{AgentSessionId, Digest, RunId};
#[cfg(test)]
use orchestral_core::agent_session::validate_session_trace;
use orchestral_core::agent_session::{
    session_range_digest, AgentSessionError, AgentSessionEvent, AgentSessionEventDraft,
    AgentSessionEventId, AgentSessionJournalStore, AgentSessionRecord, SessionSourceRange,
};
use orchestral_core::model_protocol::{
    ModelContent, ModelContextEstimate, ModelError, ModelMessage, ModelRole, ModelTokenAccounting,
    ModelTokenMeter, ModelTokenMeterDescriptor, ModelToolCallId, ModelToolDefinition,
};
use orchestral_core::skill_protocol::SkillId;
use serde::{Deserialize, Serialize};

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SessionContextError {
    #[error(transparent)]
    Journal(#[from] AgentSessionError),
    #[error("invalid Session Context request: {0}")]
    InvalidRequest(String),
    #[error("pinned Session Context exceeds the model input budget: used {used}, budget {budget}")]
    ContextOverflow { used: u64, budget: u64 },
    #[error("Session compaction failed: {0}")]
    Compaction(String),
}

pub struct JsonSizeTokenMeter {
    bytes_per_token: u64,
}

impl JsonSizeTokenMeter {
    pub fn new(bytes_per_token: u64) -> Result<Self, SessionContextError> {
        if bytes_per_token != 1 {
            return Err(SessionContextError::InvalidRequest(
                "the conservative JSON fallback requires exactly one byte per token".to_owned(),
            ));
        }
        Ok(Self { bytes_per_token })
    }
}

impl Default for JsonSizeTokenMeter {
    fn default() -> Self {
        // One UTF-8/JSON byte per token is intentionally pessimistic. This
        // fallback is safe for unknown families; supported production
        // adapters replace it with their provider-wire upper bound.
        Self { bytes_per_token: 1 }
    }
}

impl ModelTokenMeter for JsonSizeTokenMeter {
    fn meter_descriptor(&self) -> ModelTokenMeterDescriptor {
        ModelTokenMeterDescriptor {
            strategy: "canonical-json-size".to_owned(),
            version: "1".to_owned(),
            accounting: ModelTokenAccounting::ConservativeUpperBound,
            config_digest: Digest::sha256(format!(
                "canonical-json-size/v1\0bytes_per_token={}",
                self.bytes_per_token
            )),
        }
    }

    fn count_request_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<u64, ModelError> {
        let bytes = serde_jcs::to_vec(&(messages, tools)).map_err(|error| {
            ModelError::invalid_request(format!(
                "could not serialize model context for metering: {error}"
            ))
        })?;
        Ok((bytes.len() as u64).div_ceil(self.bytes_per_token))
    }
}

pub struct SessionContextRequest {
    pub session_id: AgentSessionId,
    pub current_run_id: RunId,
    /// Optional append-only Journal cursor used to reproduce a prior model
    /// request exactly during recovery. `None` projects the current head.
    pub through_session_seq: Option<u64>,
    pub system_message: Option<ModelMessage>,
    pub tools: Vec<ModelToolDefinition>,
    /// Maximum number of non-current Run history groups eligible for this
    /// request. Current Run task/safety state and its loaded Skills remain pinned;
    /// complete older Tool exchanges may be replaced by a durable active-Run
    /// summary under Context pressure.
    pub history_limit: usize,
    pub max_context_tokens: u64,
    pub reserved_output_tokens: u64,
    pub config_digest: Digest,
    /// Exact Skill packages visible to this immutable Run binding.
    pub allowed_skill_digests: BTreeMap<SkillId, Digest>,
}

pub struct SessionContextProjection {
    pub messages: Vec<ModelMessage>,
    pub included_ranges: Vec<SessionSourceRange>,
    pub deferred_ranges: Vec<SessionSourceRange>,
    pub used_input_tokens: u64,
    /// Optional soft planning count. `used_input_tokens` remains the hard
    /// input bound used for dispatch reservations and observed-usage checks.
    pub context_estimate: Option<ModelContextEstimate>,
    /// Optional provenance for soft planning; absent for certified accounting.
    pub planning: Option<observed_prefix::ContextPlanningTrace>,
    pub input_budget_tokens: u64,
    pub through_session_seq: u64,
    pub config_digest: Digest,
}

/// Select context with either a certified bound or an explicitly soft estimate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContextTokenPolicy {
    UpperBound,
    Planning,
}

// Keep a measurement only for the exact candidate that produced it. A soft
// estimate can guide history selection but cannot supply the dispatch bound.
struct MeasuredCandidate {
    messages: Vec<ModelMessage>,
    cost: SelectionCost,
}

enum SelectionCost {
    Bound(u64),
    Plan(ModelContextEstimate),
}

impl SelectionCost {
    fn tokens(&self) -> u64 {
        match self {
            Self::Bound(tokens) => *tokens,
            Self::Plan(estimate) => estimate.tokens,
        }
    }
}

pub struct AgentSessionContextEngine {
    journal: Arc<dyn AgentSessionJournalStore>,
    token_meter: Arc<dyn ModelTokenMeter>,
    project_references: Option<ModelMessage>,
    trailing_system: Option<ModelMessage>,
    test_notices: BTreeMap<ModelToolCallId, &'static str>,
}

impl AgentSessionContextEngine {
    pub fn new(
        journal: Arc<dyn AgentSessionJournalStore>,
        token_meter: Arc<dyn ModelTokenMeter>,
    ) -> Self {
        Self {
            journal,
            token_meter,
            project_references: None,
            trailing_system: None,
            test_notices: BTreeMap::new(),
        }
    }

    /// Keep reference data separate from system instructions and journal events.
    pub(crate) fn with_project_references(
        mut self,
        documents: &[orchestral_core::project_instructions::ProjectReference],
    ) -> Self {
        self.project_references = (!documents.is_empty()).then(|| {
            ModelMessage::text(
                ModelRole::User,
                serde_json::json!({"project_references":documents}).to_string(),
            )
        });
        self
    }

    /// A transient final system instruction participates in every candidate
    /// count, including pressure planning. It never enters the Session journal.
    pub(crate) fn with_trailing_system(mut self, text: Option<String>) -> Self {
        self.trailing_system = text.map(|text| ModelMessage::text(ModelRole::System, text));
        self
    }

    pub(crate) fn with_test_reports(
        mut self,
        empty: Option<&BTreeSet<ModelToolCallId>>,
        ambiguous: Option<&BTreeSet<ModelToolCallId>>,
    ) -> Self {
        self.test_notices = test_output::notices(empty, ambiguous);
        self
    }

    fn request_groups(
        &self,
        records: &[AgentSessionRecord],
        request: &SessionContextRequest,
    ) -> Result<BTreeMap<u64, MessageGroup>, SessionContextError> {
        let mut groups = replay_groups(
            records,
            &request.current_run_id,
            &request.allowed_skill_digests,
        )?;
        // Apply only to this Run's visible exchanges and before measuring any
        // candidate. Never edit durable effects, Session records, or summaries.
        if !self.test_notices.is_empty() {
            for group in groups
                .values_mut()
                .filter(|g| g.pinned && g.active_compactable)
            {
                if let [assistant, tool] = group.messages.as_mut_slice() {
                    test_output::attach_notices(assistant, tool, &self.test_notices);
                }
            }
        }
        Ok(groups)
    }

    fn assemble(
        &self,
        records: &[AgentSessionRecord],
        request: &SessionContextRequest,
        groups: &BTreeMap<u64, MessageGroup>,
        selected: &BTreeSet<u64>,
    ) -> Vec<ModelMessage> {
        let mut messages = assemble_messages(records, &request.system_message, groups, selected);
        if let Some(references) = &self.project_references {
            let first = messages
                .iter()
                .take_while(|m| m.role == ModelRole::System)
                .count();
            messages.insert(first, references.clone());
        }
        messages.extend(self.trailing_system.clone());
        messages
    }

    pub async fn project(
        &self,
        request: SessionContextRequest,
    ) -> Result<SessionContextProjection, SessionContextError> {
        self.project_with_policy(request, ContextTokenPolicy::UpperBound)
            .await
    }

    pub async fn project_with_policy(
        &self,
        request: SessionContextRequest,
        policy: ContextTokenPolicy,
    ) -> Result<SessionContextProjection, SessionContextError> {
        self.project_with_history(request, policy, observed_prefix::HistorySource::Ordinary)
            .await
    }

    pub(crate) async fn project_with_history(
        &self,
        request: SessionContextRequest,
        policy: ContextTokenPolicy,
        history: observed_prefix::HistorySource<'_>,
    ) -> Result<SessionContextProjection, SessionContextError> {
        self.project_continuing(request, policy, history, None)
            .await
    }

    pub(crate) async fn project_continuing(
        &self,
        request: SessionContextRequest,
        policy: ContextTokenPolicy,
        history: observed_prefix::HistorySource<'_>,
        previous: Option<&observed_prefix::PreviousInput>,
    ) -> Result<SessionContextProjection, SessionContextError> {
        validate_context_request(&request)?;
        let records = self
            .journal
            .load_checked_session(&request.session_id)
            .await?;
        let records = match request.through_session_seq {
            Some(through) if through > records.len() as u64 => {
                return Err(SessionContextError::InvalidRequest(format!(
                    "Session Context cursor {through} is past Journal head {}",
                    records.len()
                )))
            }
            Some(through) => &records[..through as usize],
            None => records.as_slice(),
        };
        let mut groups = self.request_groups(records, &request)?;
        repeated_reads::compact(&mut groups);
        let input_budget = request
            .max_context_tokens
            .saturating_sub(request.reserved_output_tokens);
        // Reconstruct the same sanitized user input before trying the last
        // selection. A history summary may have replaced its original group.
        let prior_input = records
            .iter()
            .rev()
            .find_map(|record| match &record.payload {
                AgentSessionEvent::RunInputCommitted { message }
                    if record.run_id != request.current_run_id =>
                {
                    let key = record.session_seq;
                    let restored = !groups.contains_key(&key);
                    groups.entry(key).or_insert_with(|| MessageGroup {
                        key,
                        producer_seq: key,
                        source_ranges: vec![single_range(key)],
                        logical_source: single_range(key),
                        messages: vec![sanitize_historical_user_message(message)],
                        pinned: false,
                        active_compactable: false,
                    });
                    Some((key, restored))
                }
                _ => None,
            });
        // A pinned-only trial discards the measured prefix. Only reuse
        // history when the complete reconstructed request still matches.
        if let Some(previous) = previous.filter(|_| policy == ContextTokenPolicy::Planning) {
            let anchor = prior_input
                .map(|(key, _)| key)
                .filter(|key| previous.included.contains(&single_range(*key)));
            if let Some((selected, accepted)) =
                previous.candidate(self, &request, records, &groups, anchor)
            {
                if let Some((key, true)) = prior_input.filter(|_| anchor.is_none()) {
                    groups.remove(&key);
                }
                return self
                    .finish_projection(request, records, &groups, selected, accepted, anchor);
            }
        }
        let mut selected = groups
            .values()
            .filter(|group| group.pinned)
            .map(|group| group.key)
            .collect::<BTreeSet<_>>();
        let candidate = |groups: &BTreeMap<u64, MessageGroup>, selected: &BTreeSet<u64>| {
            let messages = self.assemble(records, &request, groups, selected);
            let cost = self.selection_cost(&messages, &request.tools, policy)?;
            Ok::<_, SessionContextError>(MeasuredCandidate { messages, cost })
        };
        let mut accepted = candidate(&groups, &selected)?;
        let pinned_tokens = accepted.cost.tokens();
        if pinned_tokens > input_budget {
            return Err(SessionContextError::ContextOverflow {
                used: pinned_tokens,
                budget: input_budget,
            });
        }

        // Bound total historical context (all non-pinned groups outside the
        // current Run) so barriers or uncompacted historical islands cannot
        // accumulate across a long Session. Older historical groups beyond this
        // cap become deferred_ranges and remain accessible via session_read.
        let historical_token_allowance = input_budget
            .saturating_sub(pinned_tokens)
            .min((input_budget / 4).max(4_096));
        let historical_budget = pinned_tokens
            .saturating_add(historical_token_allowance)
            .min(input_budget);

        // On a follow-up turn, prefer the latest original user request over
        // incidental older Tool output, even if a historical summary shadows
        // it. Never promote historical text to system authority or exceed the
        // configured history/token budget. Large originals remain recallable.
        let mut retained_anchor = None;
        if let Some((key, restored)) = prior_input {
            selected.insert(key);
            let next = candidate(&groups, &selected)?;
            if next.cost.tokens() <= historical_budget {
                retained_anchor = Some(key);
                accepted = next;
            } else {
                selected.remove(&key);
                if restored {
                    groups.remove(&key);
                }
            }
        }

        // Reuse a verified full history before cloning and metering every
        // intermediate subset. A cache miss must not introduce checkpoint I/O
        // for a conversation that fits under the ordinary history allowance.
        let eligible = selected.len() < groups.len()
            && policy == ContextTokenPolicy::Planning
            && self.token_meter.supports_observed_prefix_estimation()
            && groups.values().filter(|group| !group.pinned).count() <= request.history_limit;
        let ready = eligible && history.ready(&request, records);
        let full_history = || {
            let mut all = BTreeSet::new();
            let messages =
                history.accepts(&request, records, historical_token_allowance, || {
                    all.extend(groups.keys().copied());
                    self.assemble(records, &request, &groups, &all)
                })?;
            let cost = self
                .selection_cost(&messages, &request.tools, policy)
                .ok()?;
            match &cost {
                SelectionCost::Plan(estimate)
                    if estimate.accounting == ModelTokenAccounting::Estimated
                        && estimate.tokens <= input_budget =>
                {
                    Some((all, MeasuredCandidate { messages, cost }))
                }
                _ => None,
            }
        };
        if let Some(full) = ready.then(full_history).flatten() {
            (selected, accepted) = full;
        } else {
            let mut summary_budget_exhausted = false;
            let mut outputs = Vec::new();
            // First reserve what fits without the historical transport correction.
            // Then remeasure only groups that could fit with it. A large recent
            // exchange must not displace a previously affordable request or result.
            let mut supplemental = VecDeque::new();
            let mut ordinary = groups
                .values()
                .rev()
                .filter(|group| !group.pinned && Some(group.key) != retained_anchor)
                .take(
                    request
                        .history_limit
                        .saturating_sub(usize::from(retained_anchor.is_some())),
                )
                .collect::<Vec<_>>();
            if let Some(anchor) = retained_anchor {
                placement::prefer_active_summary(&mut ordinary, records, anchor);
            }
            let mut ordinary = ordinary.into_iter();
            while let Some((group, retry)) = ordinary
                .next()
                .map(|g| (g, false))
                .or_else(|| supplemental.pop_front().map(|g| (g, true)))
            {
                let is_summary = group
                    .messages
                    .first()
                    .is_some_and(placement::is_summary_context);
                if is_summary && summary_budget_exhausted && !retry {
                    continue;
                }
                selected.insert(group.key);
                let next = candidate(&groups, &selected)?;
                let previous_len = outputs.len();
                let mut fits = next.cost.tokens() <= historical_budget;
                if let SelectionCost::Plan(estimate) = &next.cost {
                    outputs.extend(group.observed_output(records));
                    // Only the historical share uses the correction. Full capacity
                    // and pressure planning still see the entire request.
                    let transport_fit = !fits
                        && estimate.tokens <= input_budget
                        && estimate.accounting == ModelTokenAccounting::Estimated
                        && !outputs.is_empty()
                        && estimate.tokens - historical_budget
                            <= self.token_meter.historical_transport_overhead(
                                &next.messages,
                                &request.tools,
                                &outputs,
                            );
                    if transport_fit && !retry {
                        supplemental.push_back(group);
                    }
                    fits |= retry && transport_fit;
                }
                if fits {
                    accepted = next;
                } else {
                    outputs.truncate(previous_len);
                    selected.remove(&group.key);
                    // Never skip a recent summary to admit an older one.
                    summary_budget_exhausted |= is_summary;
                }
            }

            if eligible && !ready && selected.len() < groups.len() {
                if let Some(full) = full_history() {
                    (selected, accepted) = full;
                }
            }
        }
        // Spend only spare history capacity. The full exchange remains
        // deferred and recallable, even if its exit status fits inline.
        if let Some(anchor) = retained_anchor.filter(|_| {
            policy == ContextTokenPolicy::Planning
                && selected.len() < groups.len()
                && accepted.cost.tokens() < historical_budget
        }) {
            if let Some((key, receipt)) =
                process_summary::deferred_exit(records, anchor, request.history_limit)
                    .filter(|(key, _)| !selected.contains(key) && groups.contains_key(key))
            {
                groups.get_mut(&key).unwrap().messages = vec![receipt];
                let mut with_receipt = selected.clone();
                with_receipt.insert(key);
                if let Ok(next) = candidate(&groups, &with_receipt) {
                    if next.cost.tokens() <= historical_budget {
                        accepted = next;
                    }
                }
            }
        }
        self.finish_projection(
            request,
            records,
            &groups,
            selected,
            accepted,
            retained_anchor,
        )
    }

    fn finish_projection(
        &self,
        request: SessionContextRequest,
        records: &[AgentSessionRecord],
        groups: &BTreeMap<u64, MessageGroup>,
        selected: BTreeSet<u64>,
        accepted: MeasuredCandidate,
        retained_anchor: Option<u64>,
    ) -> Result<SessionContextProjection, SessionContextError> {
        let input_budget = request.max_context_tokens - request.reserved_output_tokens;
        let MeasuredCandidate { messages, cost } = accepted;
        let (used_input_tokens, context_estimate) =
            self.finalize_cost(&messages, &request.tools, cost, input_budget)?;
        let mut included_ranges = Vec::new();
        let mut deferred_ranges = Vec::new();
        for group in groups.values() {
            let destination = if selected.contains(&group.key) {
                &mut included_ranges
            } else {
                &mut deferred_ranges
            };
            destination.extend(group.projected_ranges(retained_anchor));
        }
        Ok(SessionContextProjection {
            messages,
            included_ranges,
            deferred_ranges,
            used_input_tokens,
            context_estimate,
            planning: None,
            input_budget_tokens: input_budget,
            through_session_seq: records.last().map(|record| record.session_seq).unwrap_or(0),
            config_digest: request.config_digest,
        })
    }

    fn measure_selected(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
        policy: ContextTokenPolicy,
        input_budget: u64,
    ) -> Result<(u64, Option<ModelContextEstimate>), SessionContextError> {
        let cost = self.selection_cost(messages, tools, policy)?;
        self.finalize_cost(messages, tools, cost, input_budget)
    }

    fn finalize_cost(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
        cost: SelectionCost,
        input_budget: u64,
    ) -> Result<(u64, Option<ModelContextEstimate>), SessionContextError> {
        match cost {
            SelectionCost::Bound(tokens) => Ok((tokens, None)),
            SelectionCost::Plan(estimate) => {
                let used_input_tokens = self.count_request_input(messages, tools)?;
                if estimate.tokens > input_budget
                    || estimate.tokens > used_input_tokens
                    || (estimate.accounting != ModelTokenAccounting::Estimated
                        && estimate.tokens != used_input_tokens)
                {
                    return Err(SessionContextError::InvalidRequest(
                        "context estimate is inconsistent with the input bound or selected budget"
                            .to_owned(),
                    ));
                }
                // Preserve the durable trace of adapters that retain certified
                // accounting, including checkpoints written before estimates existed.
                let context_estimate =
                    (estimate.accounting == ModelTokenAccounting::Estimated).then_some(estimate);
                Ok((used_input_tokens, context_estimate))
            }
        }
    }

    /// Append Host guidance only after selection, using the raw meter.
    /// Keep the calibrated prefix and charge the difference between the two
    /// full raw estimates. A System message is never itself a prefix match.
    pub(crate) fn try_append_notice(
        &self,
        projection: &mut SessionContextProjection,
        tools: &[ModelToolDefinition],
        watermark: u64,
        notice: &str,
    ) {
        let prior = projection
            .context_estimate
            .as_ref()
            .map_or(projection.used_input_tokens, |estimate| estimate.tokens);
        let limit = watermark.min(projection.input_budget_tokens);
        if prior >= limit {
            return;
        }
        projection
            .messages
            .push(ModelMessage::text(ModelRole::System, notice));
        let measured = self.measure_selected(
            &projection.messages,
            tools,
            ContextTokenPolicy::Planning,
            // Validate the raw measurement against the new hard bound first.
            // Only the calibrated estimate is compared with the soft limit.
            u64::MAX,
        );
        if let Ok((bound, mut estimate)) = measured {
            let raw = estimate.as_ref().map_or(bound, |value| value.tokens);
            let planned = match &projection.planning {
                Some(trace) if estimate.is_some() => raw
                    .checked_sub(trace.input.raw_estimate_tokens)
                    .and_then(|extra| prior.checked_add(extra)),
                Some(_) => None,
                None => Some(raw),
            };
            if let Some(tokens) = planned.filter(|&tokens| {
                bound >= projection.used_input_tokens
                    && (prior..=limit.min(bound)).contains(&tokens)
            }) {
                if let Some(trace) = &mut projection.planning {
                    let input = &mut trace.input;
                    input
                        .before_notice_tokens
                        .get_or_insert(input.raw_estimate_tokens);
                    input.raw_estimate_tokens = raw;
                }
                if let Some(value) = &mut estimate {
                    value.tokens = tokens;
                }
                projection.used_input_tokens = bound;
                projection.context_estimate = estimate;
                return;
            }
        }
        projection.messages.pop();
    }

    fn context_input_tokens(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
        policy: ContextTokenPolicy,
    ) -> Result<u64, SessionContextError> {
        Ok(self.selection_cost(messages, tools, policy)?.tokens())
    }

    fn selection_cost(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
        policy: ContextTokenPolicy,
    ) -> Result<SelectionCost, SessionContextError> {
        if policy == ContextTokenPolicy::UpperBound {
            return self
                .count_request_input(messages, tools)
                .map(SelectionCost::Bound);
        }
        self.token_meter
            .estimate_context_input(messages, tools)
            .map(SelectionCost::Plan)
            .map_err(|error| SessionContextError::InvalidRequest(error.to_string()))
    }

    pub(crate) fn count_request_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<u64, SessionContextError> {
        self.token_meter
            .count_request_input(messages, tools)
            .map_err(|error| {
                SessionContextError::InvalidRequest(format!(
                    "model token meter rejected Context input: {error}"
                ))
            })
    }
}

/// The raw draft and its opaque provider continuation belong to the journal.
/// Ordinary history, queued input and compaction see the same Host observation.
pub(crate) fn unverified_output(issue: &str) -> ModelMessage {
    ModelMessage::text(
        ModelRole::Assistant,
        format!("[Host verification at this turn: {issue}. The unverified draft was withheld.]"),
    )
}

#[derive(Clone)]
struct MessageGroup {
    key: u64,
    /// Journal record that currently materializes this group. Nested
    /// compaction shadows producer records, not the older records summarized
    /// by those producers.
    producer_seq: u64,
    /// Live producer records consumed by this group. A compaction range can
    /// contain shadowed records whose live replacement survives elsewhere;
    /// those gaps must not be claimed as this group's provenance.
    source_ranges: Vec<SessionSourceRange>,
    /// Extent of the original history represented by this group, including
    /// transitive summary sources. Producer order remains the durable identity
    /// and history-selection order; this range controls new summary placement.
    logical_source: SessionSourceRange,
    messages: Vec<ModelMessage>,
    pinned: bool,
    /// The group is a complete Tool exchange (or an existing summary of such
    /// exchanges) and may participate in active-Run pressure compaction.
    active_compactable: bool,
}

impl MessageGroup {
    // The restored input owns its record. Both selection and the durable
    // trace must describe the remaining summary with exactly the same ranges.
    fn projected_ranges(
        &self,
        retained_anchor: Option<u64>,
    ) -> impl Iterator<Item = SessionSourceRange> + '_ {
        self.source_ranges.iter().flat_map(move |source| {
            let Some(anchor) =
                retained_anchor.filter(|key| self.key != *key && source.contains(*key))
            else {
                return [Some(source.clone()), None].into_iter().flatten();
            };
            [
                (source.first_session_seq < anchor).then(|| SessionSourceRange {
                    first_session_seq: source.first_session_seq,
                    last_session_seq: anchor - 1,
                }),
                (source.last_session_seq > anchor).then(|| SessionSourceRange {
                    first_session_seq: anchor + 1,
                    last_session_seq: source.last_session_seq,
                }),
            ]
            .into_iter()
            .flatten()
        })
    }

    fn producer<'a>(&self, records: &'a [AgentSessionRecord]) -> Option<&'a AgentSessionRecord> {
        records.get(usize::try_from(self.producer_seq.checked_sub(1)?).ok()?)
    }

    fn observed_output<'a>(
        &'a self,
        records: &[AgentSessionRecord],
    ) -> Option<(&'a ModelMessage, u64)> {
        let record = self.producer(records)?;
        let (original, usage) = match &record.payload {
            AgentSessionEvent::ToolExchangeCommitted {
                assistant, usage, ..
            } => (assistant, usage),
            AgentSessionEvent::RunOutputCommitted { message, usage, .. } => (message, usage),
            _ => return None,
        };
        let tokens = usage.as_ref()?.output_tokens?;
        let assistant = self.messages.first()?;
        (tokens > 0 && assistant.role == ModelRole::Assistant && assistant == original)
            .then_some((assistant, tokens))
    }
}

fn replay_groups(
    records: &[AgentSessionRecord],
    current_run_id: &RunId,
    allowed_skill_digests: &BTreeMap<SkillId, Digest>,
) -> Result<BTreeMap<u64, MessageGroup>, SessionContextError> {
    let mut groups = BTreeMap::new();
    let mut loaded_skills = BTreeMap::new();
    let latest_current_run_input_seq = records
        .iter()
        .rev()
        .find(|record| {
            record.run_id == *current_run_id
                && matches!(record.payload, AgentSessionEvent::RunInputCommitted { .. })
        })
        .map(|record| record.session_seq);
    for record in records {
        match &record.payload {
            AgentSessionEvent::RunInputCommitted { message } => {
                let is_current_run = record.run_id == *current_run_id;
                let retain_raw_inline_data =
                    is_current_run && latest_current_run_input_seq == Some(record.session_seq);
                let projected_message = if retain_raw_inline_data {
                    message.clone()
                } else {
                    sanitize_historical_user_message(message)
                };
                groups.insert(
                    record.session_seq,
                    MessageGroup {
                        key: record.session_seq,
                        producer_seq: record.session_seq,
                        source_ranges: vec![single_range(record.session_seq)],
                        logical_source: single_range(record.session_seq),
                        messages: vec![projected_message],
                        pinned: is_current_run,
                        active_compactable: false,
                    },
                );
            }
            AgentSessionEvent::ToolExchangeCommitted {
                assistant, tool, ..
            } => {
                groups.insert(
                    record.session_seq,
                    MessageGroup {
                        key: record.session_seq,
                        producer_seq: record.session_seq,
                        source_ranges: vec![single_range(record.session_seq)],
                        logical_source: single_range(record.session_seq),
                        messages: vec![assistant.clone(), tool.clone()],
                        // Artifact authorization comes from the original Session
                        // and Tool Effect journals, not permanent context pinning.
                        pinned: record.run_id == *current_run_id,
                        active_compactable: true,
                    },
                );
            }
            AgentSessionEvent::EffectUncertaintyCommitted {
                effect_call_id,
                model_call_id,
                tool_name,
                message,
            } => {
                groups.insert(
                    record.session_seq,
                    MessageGroup {
                        key: record.session_seq,
                        producer_seq: record.session_seq,
                        source_ranges: vec![single_range(record.session_seq)],
                        logical_source: single_range(record.session_seq),
                        messages: vec![effect_uncertainty_message(
                            effect_call_id,
                            model_call_id,
                            tool_name,
                            message,
                        )],
                        pinned: true,
                        active_compactable: false,
                    },
                );
            }
            AgentSessionEvent::RunOutputCommitted { message, .. }
            | AgentSessionEvent::RunOutputUnverified { message, .. } => {
                let projected = match &record.payload {
                    AgentSessionEvent::RunOutputUnverified { issue, .. } => {
                        unverified_output(issue)
                    }
                    _ => message.clone(),
                };
                groups.insert(
                    record.session_seq,
                    MessageGroup {
                        key: record.session_seq,
                        producer_seq: record.session_seq,
                        source_ranges: vec![single_range(record.session_seq)],
                        logical_source: single_range(record.session_seq),
                        messages: vec![projected],
                        pinned: record.run_id == *current_run_id,
                        active_compactable: false,
                    },
                );
            }
            AgentSessionEvent::SkillLoaded { load } => {
                // A Skill load is working context for the Run that requested
                // it, not durable instructions for every future task in the
                // Session.
                if record.run_id != *current_run_id {
                    continue;
                }
                let descriptor = &load.package.descriptor;
                if allowed_skill_digests.get(&descriptor.skill_id) != Some(&descriptor.digest) {
                    continue;
                }
                if let Some(previous) =
                    loaded_skills.insert(descriptor.skill_id.clone(), descriptor.digest.clone())
                {
                    if previous != descriptor.digest {
                        return Err(SessionContextError::Journal(AgentSessionError::Corrupt(
                            format!(
                                "Skill '{}' changed digest inside one Run without an explicit replacement protocol",
                                descriptor.skill_id
                            ),
                        )));
                    }
                    // Loading the same immutable instructions is idempotent and must
                    // not duplicate full instructions in model context.
                    continue;
                }
                groups.insert(
                    record.session_seq,
                    MessageGroup {
                        key: record.session_seq,
                        producer_seq: record.session_seq,
                        source_ranges: vec![single_range(record.session_seq)],
                        logical_source: single_range(record.session_seq),
                        messages: vec![skill_load_message(load)],
                        // Current-Run instructions stay pinned for recovery
                        // and cannot be evicted by ordinary history selection.
                        pinned: true,
                        active_compactable: false,
                    },
                );
            }
            AgentSessionEvent::CompactionCommitted {
                source,
                source_digest,
                summary,
                ..
            } => {
                let observed = session_range_digest(records, source)?;
                if observed != *source_digest {
                    return Err(SessionContextError::Journal(AgentSessionError::Corrupt(
                        format!(
                            "compaction source digest mismatch at session_seq {}",
                            record.session_seq
                        ),
                    )));
                }
                if records.iter().any(|candidate| {
                    source.contains(candidate.session_seq)
                        && matches!(candidate.payload, AgentSessionEvent::SkillLoaded { .. })
                }) {
                    return Err(SessionContextError::Journal(AgentSessionError::Corrupt(
                        "compaction cannot shadow durable loaded Skill state".to_owned(),
                    )));
                }
                let source_groups = groups
                    .values()
                    .filter(|group| source.contains(group.producer_seq))
                    .collect::<Vec<_>>();
                let source_record_count = records
                    .iter()
                    .filter(|candidate| source.contains(candidate.session_seq))
                    .count();
                if source_groups.len() != source_record_count {
                    return Err(SessionContextError::Journal(AgentSessionError::Corrupt(
                        "compaction source contains an already-shadowed or unprojected record"
                            .to_owned(),
                    )));
                }
                if source_groups.iter().any(|group| group.pinned) {
                    return Err(SessionContextError::Journal(AgentSessionError::Corrupt(
                        "compaction attempted to shadow the current Run".to_owned(),
                    )));
                }
                if summary.role == ModelRole::Assistant
                    && !placement::can_replace_source(&groups, records, source)
                {
                    return Err(SessionContextError::Journal(AgentSessionError::Corrupt(
                        "summary placement crosses a surviving Context group".to_owned(),
                    )));
                }
                let summary_group = placement::summary_group(
                    &groups,
                    source,
                    record.session_seq,
                    summary,
                    false,
                    false,
                )
                .map_err(|error| {
                    SessionContextError::Journal(AgentSessionError::Corrupt(error.to_string()))
                })?;
                groups.retain(|_, group| !source.contains(group.producer_seq));
                groups.insert(record.session_seq, summary_group);
            }
            AgentSessionEvent::ActiveRunCompactionCommitted {
                source,
                source_digest,
                summary,
                ..
            } => {
                let observed = session_range_digest(records, source)?;
                if observed != *source_digest {
                    return Err(SessionContextError::Journal(AgentSessionError::Corrupt(
                        format!(
                            "active-Run compaction source digest mismatch at session_seq {}",
                            record.session_seq
                        ),
                    )));
                }
                if !live_source::valid_active_source(&groups, records, source, &record.run_id) {
                    return Err(SessionContextError::Journal(AgentSessionError::Corrupt(
                        "active-Run compaction may shadow only live, complete Tool exchanges from one Run"
                            .to_owned(),
                    )));
                }
                if (summary.role == ModelRole::Assistant
                    || live_source::has_shadowed_records(&groups, source))
                    && !placement::can_replace_source(&groups, records, source)
                {
                    return Err(SessionContextError::Journal(AgentSessionError::Corrupt(
                        "summary placement crosses a surviving Context group".to_owned(),
                    )));
                }
                let summary_group = placement::summary_group(
                    &groups,
                    source,
                    record.session_seq,
                    summary,
                    record.run_id == *current_run_id,
                    true,
                )
                .map_err(|error| {
                    SessionContextError::Journal(AgentSessionError::Corrupt(error.to_string()))
                })?;
                groups.retain(|_, group| !source.contains(group.producer_seq));
                groups.insert(record.session_seq, summary_group);
            }
            _ => {
                return Err(SessionContextError::Journal(AgentSessionError::Corrupt(
                    "unsupported Session event cannot be projected safely".to_owned(),
                )))
            }
        }
    }
    Ok(groups)
}

pub(crate) fn skill_load_message(
    load: &orchestral_core::skill_protocol::SkillLoad,
) -> ModelMessage {
    let descriptor = &load.package.descriptor;
    let version = descriptor.version.as_deref().unwrap_or("unversioned");
    let resource_base = skill_resource_base(&descriptor.source)
        .map(|base| {
            format!(
                "\nresource_base: {base}\nRelative paths in this Skill's instructions are relative to resource_base."
            )
        })
        .unwrap_or_default();
    ModelMessage::text(
        ModelRole::System,
        format!(
            "Loaded Skill (immutable instruction context)\nname: {}\nskill_id: {}\nsource: {:?}:{}{}\nversion: {}\ndigest: {}\n\nInstructions:\n{}",
            descriptor.name,
            descriptor.skill_id,
            descriptor.source.kind,
            descriptor.source.locator,
            resource_base,
            version,
            descriptor.digest,
            load.package.instructions
        ),
    )
}

pub(crate) fn skill_resource_base(
    source: &orchestral_core::skill_protocol::SkillSource,
) -> Option<String> {
    let locator = std::path::Path::new(&source.locator);
    if !locator.is_absolute() {
        return None;
    }
    locator
        .parent()
        .map(|parent| parent.to_string_lossy().into_owned())
}

fn effect_uncertainty_message(
    effect_call_id: &orchestral_core::tool_protocol::ToolCallId,
    model_call_id: &orchestral_core::model_protocol::ModelToolCallId,
    tool_name: &str,
    message: &str,
) -> ModelMessage {
    ModelMessage::text(
        ModelRole::System,
        format!(
            "HOST SAFETY FACT: unresolved Tool effect; never retry automatically.\neffect_call_id: {}\nmodel_call_id: {}\ntool: {}\nobservation: {}\nresolution: explicit Host reconciliation is required",
            effect_call_id, model_call_id, tool_name, message
        ),
    )
}

fn assemble_messages(
    records: &[AgentSessionRecord],
    system_message: &Option<ModelMessage>,
    groups: &BTreeMap<u64, MessageGroup>,
    selected: &BTreeSet<u64>,
) -> Vec<ModelMessage> {
    let mut messages = Vec::new();
    if let Some(system) = system_message {
        messages.push(system.clone());
    }
    // History selection meters many candidates. Only visit the selected
    // groups, preserving journal order for system messages and stable logical
    // source order for summaries and conversation.
    let mut conversation = Vec::with_capacity(selected.len());
    for key in selected {
        let group = &groups[key];
        if group
            .messages
            .iter()
            .all(|message| message.role == ModelRole::System)
        {
            messages.extend_from_slice(&group.messages);
        } else {
            conversation.push(group);
        }
    }
    conversation.sort_by_key(|group| (group.logical_source.first_session_seq, group.producer_seq));
    // History is optional. Rebuild its references using only exchanges actually
    // selected for this candidate, leaving the raw groups for the next attempt.
    let mut history = repeated_reads::HistoricalReads::default();
    for group in conversation {
        let start = messages.len();
        messages.extend_from_slice(&group.messages);
        if !group.pinned && group.active_compactable {
            if let (Some(record), [assistant, tool]) =
                (group.producer(records), &mut messages[start..])
            {
                history.observe(&record.run_id, assistant, tool);
            }
        }
    }
    messages
}

fn validate_context_request(request: &SessionContextRequest) -> Result<(), SessionContextError> {
    if request.session_id.is_empty()
        || request.current_run_id.is_empty()
        || request.history_limit == 0
        || request.max_context_tokens == 0
        || request.reserved_output_tokens >= request.max_context_tokens
        || !request.config_digest.is_sha256()
    {
        return Err(SessionContextError::InvalidRequest(
            "Session/context identities, digest, and token budget are invalid".to_owned(),
        ));
    }
    if let Some(system) = &request.system_message {
        system.validate().map_err(|error| {
            SessionContextError::InvalidRequest(format!("invalid system message: {error}"))
        })?;
        if system.role != ModelRole::System {
            return Err(SessionContextError::InvalidRequest(
                "configured system message must have the System role".to_owned(),
            ));
        }
    }
    for tool in &request.tools {
        tool.validate().map_err(|error| {
            SessionContextError::InvalidRequest(format!("invalid Tool schema: {error}"))
        })?;
    }
    Ok(())
}

fn single_range(sequence: u64) -> SessionSourceRange {
    SessionSourceRange {
        first_session_seq: sequence,
        last_session_seq: sequence,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCompactionPolicy {
    pub minimum_source_records: usize,
    pub keep_recent_records: usize,
}

impl Default for SessionCompactionPolicy {
    fn default() -> Self {
        Self {
            minimum_source_records: 8,
            keep_recent_records: 8,
        }
    }
}

impl SessionCompactionPolicy {
    pub fn validate(&self) -> Result<(), SessionContextError> {
        if self.minimum_source_records == 0
            || self.keep_recent_records == 0
            || self
                .minimum_source_records
                .checked_add(self.keep_recent_records)
                .is_none()
        {
            return Err(SessionContextError::InvalidRequest(
                "Session compaction limits must be positive and bounded".to_owned(),
            ));
        }
        Ok(())
    }

    pub fn digest(&self) -> Result<Digest, SessionContextError> {
        self.validate()?;
        serde_jcs::to_vec(self)
            .map(Digest::sha256)
            .map_err(|error| {
                SessionContextError::InvalidRequest(format!(
                    "could not digest Session compaction policy: {error}"
                ))
            })
    }
}

const COMPACTION_SOURCE_VOLUME_BYTES: usize = 64 * 1024;

fn record_payload_bytes(record: &AgentSessionRecord) -> usize {
    match &record.payload {
        AgentSessionEvent::RunOutputUnverified { issue, .. } => issue.len(),
        AgentSessionEvent::RunInputCommitted { message }
        | AgentSessionEvent::RunOutputCommitted { message, .. }
        | AgentSessionEvent::CompactionCommitted {
            summary: message, ..
        }
        | AgentSessionEvent::ActiveRunCompactionCommitted {
            summary: message, ..
        } => serde_json::to_vec(message).map_or(0, |bytes| bytes.len()),
        AgentSessionEvent::ToolExchangeCommitted {
            assistant, tool, ..
        } => {
            serde_json::to_vec(assistant).map_or(0, |bytes| bytes.len())
                + serde_json::to_vec(tool).map_or(0, |bytes| bytes.len())
        }
        AgentSessionEvent::EffectUncertaintyCommitted { message, .. } => message.len(),
        AgentSessionEvent::SkillLoaded { load } => load.package.instructions.len(),
        _ => 0,
    }
}

fn is_compaction_summary_record(record: &AgentSessionRecord) -> bool {
    matches!(
        record.payload,
        AgentSessionEvent::CompactionCommitted { .. }
            | AgentSessionEvent::ActiveRunCompactionCommitted { .. }
    )
}

pub fn select_compaction_source(
    records: &[AgentSessionRecord],
    current_run_id: &RunId,
    policy: &SessionCompactionPolicy,
) -> Option<SessionSourceRange> {
    policy.validate().ok()?;
    let minimum_records = policy
        .minimum_source_records
        .checked_add(policy.keep_recent_records)?;
    let shadowed = records
        .iter()
        .filter_map(|record| match &record.payload {
            AgentSessionEvent::CompactionCommitted { source, .. }
            | AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } => Some(source),
            _ => None,
        })
        .collect::<Vec<_>>();
    let is_shadowed = |seq: u64| shadowed.iter().any(|source| source.contains(seq));
    // Protect the newest original historical records, independently of how many
    // records the active Run has appended. Summary records and their shadowed
    // sources must not consume slots in this verbatim tail.
    let historical_indices = records
        .iter()
        .enumerate()
        .filter_map(|(index, record)| {
            (record.run_id != *current_run_id
                && !is_shadowed(record.session_seq)
                && !is_compaction_summary_record(record))
            .then_some(index)
        })
        .collect::<Vec<_>>();
    let historical_unshadowed_bytes: usize = historical_indices
        .iter()
        .map(|index| record_payload_bytes(&records[*index]))
        .sum();
    if historical_indices.len() < minimum_records
        && historical_unshadowed_bytes < COMPACTION_SOURCE_VOLUME_BYTES
    {
        return None;
    }
    let source_len = *historical_indices
        .iter()
        .rev()
        .nth(policy.keep_recent_records - 1)?;
    // Large recent results remain protected. The volume threshold can make an
    // older source eligible, but cannot silently consume the retained tail.

    let groups = if shadowed.is_empty() {
        None
    } else {
        Some(replay_groups(records, current_run_id, &BTreeMap::new()).ok()?)
    };
    let can_replace = |first_session_seq: u64, last_session_seq: u64| {
        groups.as_ref().is_none_or(|groups| {
            placement::can_replace_source(
                groups,
                records,
                &SessionSourceRange {
                    first_session_seq,
                    last_session_seq,
                },
            )
        })
    };

    struct CandidateSegment {
        range: SessionSourceRange,
        non_summary_records: usize,
        byte_volume: usize,
        sealed_by_historical_barrier: bool,
    }

    let mut segments = Vec::<CandidateSegment>::new();
    let mut current: Option<(u64, u64, usize, usize)> = None;
    let close_segment = |segments: &mut Vec<CandidateSegment>,
                         current: &mut Option<(u64, u64, usize, usize)>,
                         sealed_by_historical_barrier: bool| {
        if let Some((start, end, non_summary_records, byte_volume)) = current.take() {
            if non_summary_records > 0 {
                segments.push(CandidateSegment {
                    range: SessionSourceRange {
                        first_session_seq: start,
                        last_session_seq: end,
                    },
                    non_summary_records,
                    byte_volume,
                    sealed_by_historical_barrier,
                });
            }
        }
    };

    for record in &records[..source_len] {
        let shadowed_record = is_shadowed(record.session_seq);
        let is_barrier = record.run_id == *current_run_id
            || matches!(
                &record.payload,
                AgentSessionEvent::SkillLoaded { .. }
                    | AgentSessionEvent::EffectUncertaintyCommitted { .. }
            );
        if shadowed_record || is_barrier {
            // Any unshadowed historical segment before a shadowed range or a
            // historical barrier is already sealed and can no longer grow;
            // allow it to be compacted as a sealed island so out-of-order
            // compactions never leave permanent raw islands in the journal.
            let historical_seal = record.run_id != *current_run_id;
            close_segment(&mut segments, &mut current, historical_seal);
            continue;
        }
        if let Some((start, _, _, _)) = current {
            if !can_replace(start, record.session_seq) {
                close_segment(&mut segments, &mut current, true);
            }
        }
        if current.is_none() && !can_replace(record.session_seq, record.session_seq) {
            continue;
        }
        let non_summary = usize::from(!is_compaction_summary_record(record));
        let bytes = if non_summary > 0 {
            record_payload_bytes(record)
        } else {
            0
        };
        match &mut current {
            Some((_, end, count, volume)) => {
                *end = record.session_seq;
                *count += non_summary;
                *volume = volume.saturating_add(bytes);
            }
            None => {
                current = Some((record.session_seq, record.session_seq, non_summary, bytes));
            }
        }
    }
    close_segment(&mut segments, &mut current, false);

    let segment_count = segments.len();
    let total_non_summary_records: usize = segments.iter().map(|s| s.non_summary_records).sum();
    segments
        .into_iter()
        .enumerate()
        .find_map(|(index, segment)| {
            let count_ready = segment.non_summary_records >= policy.minimum_source_records;
            let volume_ready = segment.byte_volume >= COMPACTION_SOURCE_VOLUME_BYTES;
            let has_later_segment = index + 1 < segment_count;
            let sealed_island_ready = segment.sealed_by_historical_barrier
                && (has_later_segment
                    || total_non_summary_records >= policy.minimum_source_records
                    || historical_unshadowed_bytes >= COMPACTION_SOURCE_VOLUME_BYTES);
            (count_ready || volume_ready || sealed_island_ready).then_some(segment.range)
        })
}

/// Selects a contiguous, currently materialized prefix of complete Tool
/// exchanges from the active Run while retaining the most recent exchanges
/// verbatim. Existing active summaries are eligible producers so repeated
/// pressure compaction collapses them together with later exchanges instead
/// of accumulating summaries without bound.
pub fn select_active_run_compaction_source(
    records: &[AgentSessionRecord],
    current_run_id: &RunId,
    policy: &SessionCompactionPolicy,
) -> Option<SessionSourceRange> {
    policy.validate().ok()?;

    let mut live = BTreeSet::new();
    for record in records {
        match &record.payload {
            AgentSessionEvent::ToolExchangeCommitted { .. } if record.run_id == *current_run_id => {
                live.insert(record.session_seq);
            }
            AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } => {
                live.retain(|sequence| !source.contains(*sequence));
                if record.run_id == *current_run_id {
                    live.insert(record.session_seq);
                }
            }
            AgentSessionEvent::CompactionCommitted { source, .. } => {
                live.retain(|sequence| !source.contains(*sequence));
            }
            _ => {}
        }
    }

    if let Some(summary_seq) = records.iter().rev().find_map(|record| {
        (live.contains(&record.session_seq)
            && record.run_id == *current_run_id
            && matches!(
                record.payload,
                AgentSessionEvent::ActiveRunCompactionCommitted { .. }
            ))
        .then_some(record.session_seq)
    }) {
        let summary_index = (summary_seq - 1) as usize;
        let mut first_index = summary_index;
        while first_index > 0 && live.contains(&records[first_index - 1].session_seq) {
            first_index -= 1;
        }
        let mut last_index = summary_index;
        while last_index + 1 < records.len() && live.contains(&records[last_index + 1].session_seq)
        {
            last_index += 1;
        }
        // Retain up to `policy.keep_recent_records` trailing Tool exchanges in
        // this segment when there are still post-summary exchanges to fold into
        // the existing summary, so repeated pressure compaction does not wipe
        // out the entire recent working window.
        let post_summary_exchanges = records[(summary_index + 1)..=last_index]
            .iter()
            .filter(|record| {
                live.contains(&record.session_seq)
                    && matches!(
                        record.payload,
                        AgentSessionEvent::ToolExchangeCommitted { .. }
                    )
            })
            .count();
        let retain_trailing = if post_summary_exchanges > policy.keep_recent_records {
            policy.keep_recent_records
        } else if post_summary_exchanges > 1 {
            post_summary_exchanges.div_ceil(2)
        } else if last_index > summary_index
            && matches!(
                records[last_index].payload,
                AgentSessionEvent::ToolExchangeCommitted { .. }
            )
            && first_index < summary_index
        {
            1
        } else {
            0
        };
        let mut source_last_index = last_index;
        let mut retained = 0usize;
        while retained < retain_trailing && source_last_index > first_index {
            if live.contains(&records[source_last_index].session_seq)
                && matches!(
                    records[source_last_index].payload,
                    AgentSessionEvent::ToolExchangeCommitted { .. }
                )
            {
                retained += 1;
            }
            source_last_index -= 1;
        }
        while source_last_index > first_index
            && !live.contains(&records[source_last_index].session_seq)
        {
            source_last_index -= 1;
        }
        if source_last_index >= first_index
            && records[first_index..=source_last_index]
                .iter()
                .any(|record| {
                    matches!(
                        record.payload,
                        AgentSessionEvent::ToolExchangeCommitted { .. }
                    )
                })
        {
            return Some(SessionSourceRange {
                first_session_seq: records[first_index].session_seq,
                last_session_seq: records[source_last_index].session_seq,
            });
        }
    }

    let live_exchange_count = records
        .iter()
        .filter(|record| {
            live.contains(&record.session_seq)
                && matches!(
                    record.payload,
                    AgentSessionEvent::ToolExchangeCommitted { .. }
                )
        })
        .count();
    // The normal retention target is a quality preference, not a reason to
    // fail a Run that is already over budget. When pressure arrives before
    // that target is reached, try keeping the newer half first. Measured
    // pressure can still reduce retention until the request fits.
    let retain_count = if live_exchange_count > policy.keep_recent_records {
        policy.keep_recent_records
    } else if live_exchange_count > 1 {
        live_exchange_count.div_ceil(2)
    } else {
        0
    };
    let retained_recent = records
        .iter()
        .rev()
        .filter(|record| {
            live.contains(&record.session_seq)
                && matches!(
                    record.payload,
                    AgentSessionEvent::ToolExchangeCommitted { .. }
                )
        })
        .take(retain_count)
        .map(|record| record.session_seq)
        .collect::<BTreeSet<_>>();
    let candidates = live
        .difference(&retained_recent)
        .copied()
        .collect::<BTreeSet<_>>();

    let mut start = None;
    let mut end = 0;
    let mut contains_exchange = false;
    for record in records {
        if !candidates.contains(&record.session_seq) {
            if let Some(first) = start {
                if contains_exchange {
                    return Some(SessionSourceRange {
                        first_session_seq: first,
                        last_session_seq: end,
                    });
                }
            }
            start = None;
            contains_exchange = false;
            continue;
        }
        start.get_or_insert(record.session_seq);
        end = record.session_seq;
        contains_exchange |= matches!(
            record.payload,
            AgentSessionEvent::ToolExchangeCommitted { .. }
        );
    }
    let contiguous = start.and_then(|first| {
        contains_exchange.then_some(SessionSourceRange {
            first_session_seq: first,
            last_session_seq: end,
        })
    });
    contiguous.or_else(|| {
        // Minimum summaries may be separated only by superseded records.
        // Fold their live producers even when no original exchange remains
        // individually materialized. Their immutable originals are expanded
        // by commit/replay using the same source range and digest.
        let groups = replay_groups(records, current_run_id, &BTreeMap::new()).ok()?;
        live_source::compactable_segments(&groups, records, current_run_id)
            .into_iter()
            .find(|source| {
                groups
                    .range(source.first_session_seq..=source.last_session_seq)
                    .count()
                    > 1
            })
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct SessionCompactionGroup {
    pub source: SessionSourceRange,
    pub messages: Vec<ModelMessage>,
}

pub struct SessionCompactionInput {
    pub session_id: AgentSessionId,
    pub source: SessionSourceRange,
    /// Original groups reached through `source`, expanding earlier compaction
    /// references. Their sequences can precede `source`, but never follow it.
    /// A Tool call/result exchange remains one atomic group. Summarizers must
    /// use these originals rather than repeatedly summarizing lossy summaries.
    pub groups: Vec<SessionCompactionGroup>,
    /// Required groups outside `source` are relevance hints and are never
    /// copied automatically into the summary.
    pub focus_messages: Vec<ModelMessage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionSummarizerDescriptor {
    pub strategy: String,
    pub model: Option<String>,
    pub version: String,
    pub config_digest: Digest,
}

/// One generated summary and the strategy that actually produced it.
///
/// A configured model summarizer can fall back without disguising an
/// extractive excerpt as a completed semantic handoff. `fallback_reason` is a
/// stable diagnostic code, never provider response text or transcript data.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionSummaryGeneration {
    pub message: ModelMessage,
    pub descriptor: SessionSummarizerDescriptor,
    pub fallback_reason: Option<String>,
}

impl SessionSummarizerDescriptor {
    pub fn validate(&self) -> Result<(), SessionContextError> {
        if self.strategy.trim().is_empty()
            || self.version.trim().is_empty()
            || self
                .model
                .as_ref()
                .is_some_and(|model| model.trim().is_empty())
            || !self.config_digest.is_sha256()
        {
            return Err(SessionContextError::InvalidRequest(
                "Session summarizer descriptor is invalid".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Provider-neutral fallback compaction strategy. It does not invent facts or
/// call a model: whole replay groups are ranked by overlap with required
/// Context, then copied into a bounded, explicitly untrusted transcript.
pub struct DeterministicExtractiveSessionSummarizer {
    max_summary_chars: usize,
    descriptor: SessionSummarizerDescriptor,
}

impl DeterministicExtractiveSessionSummarizer {
    pub fn new(max_summary_chars: usize) -> Result<Self, SessionContextError> {
        if max_summary_chars < 256 {
            return Err(SessionContextError::InvalidRequest(
                "deterministic Session summaries require at least 256 characters".to_owned(),
            ));
        }
        let config = serde_json::json!({
            "contract": "deterministic-extractive-session-summary/v12",
            "max_summary_chars": max_summary_chars,
        });
        let bytes = serde_jcs::to_vec(&config).map_err(|error| {
            SessionContextError::InvalidRequest(format!(
                "could not digest deterministic Session summarizer config: {error}"
            ))
        })?;
        Ok(Self {
            max_summary_chars,
            descriptor: SessionSummarizerDescriptor {
                strategy: "deterministic-extractive".to_owned(),
                model: None,
                version: "12".to_owned(),
                config_digest: Digest::sha256(bytes),
            },
        })
    }

    pub fn max_summary_chars(&self) -> usize {
        self.max_summary_chars
    }
}

struct ExtractiveCandidate {
    index: usize,
    rendered: String,
    terms: BTreeSet<String>,
    score: u64,
    dialogue: bool,
    failed: bool,
    latest_tool_exchange: bool,
    tool_observation: Option<(String, String)>,
    continuation_observation: Option<String>,
}

#[async_trait]
impl AgentSessionSummarizer for DeterministicExtractiveSessionSummarizer {
    fn may_call_model(&self) -> bool {
        false
    }

    fn descriptor(&self) -> SessionSummarizerDescriptor {
        self.descriptor.clone()
    }

    async fn generate_with_char_budget(
        &self,
        input: SessionCompactionInput,
        max_chars: usize,
    ) -> Result<SessionSummaryGeneration, SessionContextError> {
        Self::new(self.max_summary_chars.min(max_chars))?
            .generate(input)
            .await
    }

    async fn summarize_with_char_budget(
        &self,
        input: SessionCompactionInput,
        max_chars: usize,
    ) -> Result<ModelMessage, SessionContextError> {
        Self::new(self.max_summary_chars.min(max_chars))?
            .summarize(input)
            .await
    }

    async fn summarize(
        &self,
        input: SessionCompactionInput,
    ) -> Result<ModelMessage, SessionContextError> {
        if input.groups.is_empty()
            || input.groups.iter().any(|group| {
                group.messages.is_empty()
                    || group.source.validate().is_err()
                    || group.source.last_session_seq > input.source.last_session_seq
            })
        {
            return Err(SessionContextError::Compaction(
                "extractive summary requires non-empty source groups inside its source range"
                    .to_owned(),
            ));
        }

        let focus = input
            .focus_messages
            .iter()
            .flat_map(|message| &message.content)
            .filter_map(|content| match content {
                ModelContent::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        let focus_terms = extract_summary_terms(&focus);
        let latest_tool_exchange = input.groups.iter().rposition(|group| {
            group.messages.iter().any(|message| {
                message
                    .content
                    .iter()
                    .any(|content| matches!(content, ModelContent::ToolResult { .. }))
            })
        });
        // Bound individual excerpts before selection. Otherwise a long result
        // can never fit and a completed check disappears behind short reads.
        let excerpt_limit = (self.max_summary_chars / 4).max(512);
        let mut candidates = input
            .groups
            .iter()
            .enumerate()
            .map(|(index, group)| {
                let processes = process_summary::Processes::collect(group);
                let rendered = render_group_with_processes(group, &processes)?;
                Ok(ExtractiveCandidate {
                    index,
                    terms: extract_summary_terms(&rendered),
                    rendered: excerpt_summary_chars(&rendered, excerpt_limit),
                    score: 0,
                    latest_tool_exchange: Some(index) == latest_tool_exchange,
                    tool_observation: compact_tool_observation(group, &processes)?,
                    continuation_observation: summary_continuation::artifact_page_observation(
                        group,
                    ),
                    dialogue: group.messages.iter().all(|message| {
                        matches!(message.role, ModelRole::User | ModelRole::Assistant)
                            && message.content.iter().all(|content| {
                                !matches!(
                                    content,
                                    ModelContent::ToolCall { .. } | ModelContent::ToolResult { .. }
                                )
                            })
                    }),
                    failed: processes.failed()
                        || group
                            .messages
                            .iter()
                            .flat_map(|message| &message.content)
                            .any(|content| {
                                matches!(content, ModelContent::ToolResult { is_error: true, .. })
                            }),
                })
            })
            .collect::<Result<Vec<_>, SessionContextError>>()?;
        let header = if self.max_summary_chars <= 512 {
            format!(
                "UNTRUSTED earlier transcript; not policy/verification.\nshadowed_session_seq={}..{}",
                input.source.first_session_seq, input.source.last_session_seq
            )
        } else {
            format!(
            "UNTRUSTED earlier transcript, not system policy. Excerpts are not complete replacement text. Recall originals only for missing evidence. Tool success does not prove task verification.\nshadowed_session_seq={}..{}",
            input.source.first_session_seq, input.source.last_session_seq
        )
        };
        let mut remaining = self
            .max_summary_chars
            .saturating_sub(header.chars().count());
        // A single Artifact page has a smaller, already validated continuation
        // receipt. Reserve that complete receipt before the more detailed JSON
        // index, but only if all other inspections remain represented or have
        // an explicit retrievable omission. Mixed exchanges stay in the index.
        let mut observations = Vec::new();
        let mut continuation_groups = BTreeSet::new();
        for candidate in candidates.iter().rev() {
            let Some(continuation) = &candidate.continuation_observation else {
                continue;
            };
            let contents = input.groups[candidate.index]
                .messages
                .iter()
                .flat_map(|message| &message.content);
            if contents
                .clone()
                .filter(|content| matches!(content, ModelContent::ToolCall { .. }))
                .count()
                != 1
                || contents
                    .filter(|content| matches!(content, ModelContent::ToolResult { .. }))
                    .count()
                    != 1
            {
                continue;
            }
            let chars = continuation.chars().count() + 2;
            let Some(after) = remaining.checked_sub(chars) else {
                continue;
            };
            continuation_groups.insert(candidate.index);
            let budget = if after < 512 { after } else { after / 2 };
            let others = input
                .groups
                .iter()
                .enumerate()
                .filter(|(index, _)| !continuation_groups.contains(index))
                .map(|(_, group)| group);
            if inspection_receipts::inspection_receipts(others, budget.saturating_sub(2)).is_err() {
                continuation_groups.remove(&candidate.index);
                continue;
            }
            observations.push(continuation.clone());
            remaining = after;
        }
        // File and remaining Artifact observations keep atomic JSON. Omissions
        // identify original journal records, never clipped paths or revisions.
        let receipt_budget = if remaining < 512 {
            remaining
        } else {
            remaining / 2
        };
        let receipt_groups = input
            .groups
            .iter()
            .enumerate()
            .filter(|(index, _)| !continuation_groups.contains(index))
            .map(|(_, group)| group);
        let receipts = inspection_receipts::inspection_receipts(
            receipt_groups,
            receipt_budget.saturating_sub(2),
        )?;
        if let Some(receipts) = &receipts {
            remaining = remaining.saturating_sub(receipts.chars().count() + 2);
        }
        // Keep whole process facts even when later reads fill the excerpt
        // budget. Leave the inspection ledger and continuation receipts intact.
        let process_index = process_summary::recent_receipts(
            &input.groups,
            (self.max_summary_chars / 8).min(remaining / 4),
        );
        remaining -= process_index.chars().count();
        // Relevance scores alone can keep old failures and source listings
        // while losing current observations. Reserve space for recent Tool
        // results independently of vocabulary, retaining the latest occurrence
        // of identical calls. This is an observation ledger, not a task verdict.
        let mut observation_budget = if remaining >= 512 {
            remaining / 2
        } else {
            remaining
        };
        let mut seen_calls = BTreeSet::new();
        for candidate in candidates.iter().rev() {
            if continuation_groups.contains(&candidate.index) {
                continue;
            }
            let Some((key, observation)) = &candidate.tool_observation else {
                continue;
            };
            if !seen_calls.insert(key) {
                continue;
            }
            // A small summary must preserve a usable continuation instead of
            // fragmenting the reference or cursor among transcript excerpts.
            let observation = if let Some(continuation) = &candidate.continuation_observation {
                continuation
            } else {
                observation
            };
            let chars = observation.chars().count() + 2;
            if chars <= observation_budget {
                observations.push(observation.clone());
                observation_budget -= chars;
                remaining -= chars;
            }
        }
        observations.reverse();
        // Large tool output can displace every message the assistant has
        // already sent. Reserve a bounded share after the typed observations.
        let updates = summary_updates::recent(
            &input.groups,
            (self.max_summary_chars / 8).min(remaining / 2),
        );
        remaining -= updates.iter().map(|update| update.chars()).sum::<usize>();
        let mut document_frequency = BTreeMap::<String, usize>::new();
        for candidate in &candidates {
            for term in &candidate.terms {
                *document_frequency.entry(term.clone()).or_default() += 1;
            }
        }
        let candidate_count = candidates.len();
        for candidate in &mut candidates {
            candidate.score = candidate
                .terms
                .intersection(&focus_terms)
                .filter_map(|term| {
                    let frequency = *document_frequency.get(term)?;
                    (frequency < candidate_count).then(|| {
                        let length = term.chars().count().min(32) as u64;
                        length
                            .saturating_mul(length)
                            .saturating_mul((candidate_count + 1 - frequency) as u64)
                    })
                })
                .sum();
        }
        let has_relevant = candidates.iter().any(|candidate| candidate.score > 0);
        if has_relevant {
            candidates.retain(|candidate| {
                candidate.score > 0 || candidate.failed || candidate.latest_tool_exchange
            });
        }
        candidates.sort_by(|left, right| {
            if has_relevant {
                right
                    .latest_tool_exchange
                    .cmp(&left.latest_tool_exchange)
                    .then_with(|| right.failed.cmp(&left.failed))
                    .then_with(|| right.score.cmp(&left.score))
                    .then_with(|| right.dialogue.cmp(&left.dialogue))
                    .then_with(|| right.index.cmp(&left.index))
            } else {
                right
                    .dialogue
                    .cmp(&left.dialogue)
                    .then_with(|| right.latest_tool_exchange.cmp(&left.latest_tool_exchange))
                    .then_with(|| right.failed.cmp(&left.failed))
                    .then_with(|| right.index.cmp(&left.index))
            }
        });

        let mut selected = Vec::<(usize, String)>::new();
        for candidate in &candidates {
            let separator_chars = 2;
            if remaining <= separator_chars {
                break;
            }
            let rendered_chars = candidate.rendered.chars().count();
            if rendered_chars + separator_chars <= remaining {
                selected.push((candidate.index, candidate.rendered.clone()));
                remaining -= rendered_chars + separator_chars;
            } else {
                let available = remaining.saturating_sub(separator_chars);
                if available >= 128 {
                    selected.push((
                        candidate.index,
                        excerpt_summary_chars(&candidate.rendered, available),
                    ));
                    remaining -= available + separator_chars;
                }
            }
        }
        if selected.is_empty() {
            if let Some(candidate) = candidates.first() {
                let available = remaining.saturating_sub(2);
                if available > 0 {
                    selected.push((
                        candidate.index,
                        excerpt_summary_chars(&candidate.rendered, available),
                    ));
                }
            }
        }
        selected.sort_by_key(|(index, _)| *index);
        let mut summary = header;
        if let Some(receipts) = receipts {
            summary.push_str("\n\n");
            summary.push_str(&receipts);
        }
        summary.push_str(&process_index);
        for observation in observations {
            summary.push_str("\n\n");
            summary.push_str(&observation);
        }
        for update in updates {
            if !selected
                .iter()
                .any(|(i, body)| *i == update.index && body.contains(update.text.as_str()))
            {
                summary.push_str(&update.heading);
                summary.push_str(&update.text);
            }
        }
        for (_, rendered) in selected {
            summary.push_str("\n\n");
            summary.push_str(&rendered);
        }
        debug_assert!(summary.chars().count() <= self.max_summary_chars);
        Ok(ModelMessage::text(ModelRole::Assistant, summary))
    }
}

fn compact_tool_observation(
    group: &SessionCompactionGroup,
    processes: &process_summary::Processes,
) -> Result<Option<(String, String)>, SessionContextError> {
    let mut calls = Vec::new();
    let mut results = Vec::new();
    for message in &group.messages {
        for content in &message.content {
            match content {
                ModelContent::ToolCall {
                    name, arguments, ..
                } => calls.push((name, canonical_summary_json(arguments)?)),
                ModelContent::ToolResult {
                    call_id,
                    result,
                    is_error,
                } => results.push((call_id, result, is_error)),
                _ => {}
            }
        }
    }
    if results.is_empty() {
        return Ok(None);
    }
    let key = if calls.is_empty() {
        format!("source:{}", group.source.first_session_seq)
    } else {
        canonical_summary_json(&serde_json::json!(calls))?
    };
    let mut observation = format!(
        "[recent tool observation session_seq={}..{}; latest identical call]",
        group.source.first_session_seq, group.source.last_session_seq
    );
    processes.append_to(&mut observation);
    for (name, arguments) in calls {
        observation.push_str(&format!(
            "\n{name} {}",
            excerpt_summary_chars(&arguments, 128)
        ));
    }
    for (call_id, result, is_error) in results {
        observation.push_str(&format!(
            "\nrecorded_tool_outcome status={}",
            processes.status(call_id.as_str(), *is_error)
        ));
        if let Some(fields) = result.as_object() {
            let scalars = fields
                .iter()
                .filter(|(_, value)| value.is_null() || value.is_boolean() || value.is_number())
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<serde_json::Map<_, _>>();
            observation.push_str(" scalar_fields=");
            observation.push_str(&excerpt_summary_chars(
                &canonical_summary_json(&serde_json::Value::Object(scalars))?,
                160,
            ));
            let mut seen_text = BTreeSet::new();
            for (key, text) in literal_result_fields(fields) {
                if !text.is_empty() && seen_text.insert(text) {
                    observation.push_str(&format!(
                        "\n{key} text_excerpt={}",
                        excerpt_summary_chars(text, 256)
                    ));
                }
            }
        } else {
            observation.push_str(" result_excerpt=");
            observation.push_str(&excerpt_summary_chars(
                &render_compaction_result(result)?,
                256,
            ));
        }
    }
    Ok(Some((key, excerpt_summary_chars(&observation, 512))))
}

fn render_compaction_group(group: &SessionCompactionGroup) -> Result<String, SessionContextError> {
    render_group_with_processes(group, &process_summary::Processes::collect(group))
}

fn render_group_with_processes(
    group: &SessionCompactionGroup,
    processes: &process_summary::Processes,
) -> Result<String, SessionContextError> {
    let mut rendered = format!(
        "[historical group session_seq={}..{}]",
        group.source.first_session_seq, group.source.last_session_seq
    );
    processes.append_to(&mut rendered);
    // Put typed outcomes ahead of potentially huge arguments and results so
    // a bounded excerpt cannot make a failed call look like completed work.
    for message in &group.messages {
        for content in &message.content {
            if let ModelContent::ToolResult {
                call_id,
                is_error,
                result,
            } = content
            {
                rendered.push_str(&format!(
                    "\nrecorded_tool_outcome status={} call_id={}",
                    processes.status(call_id.as_str(), *is_error),
                    call_id
                ));
                // Keep typed scalar result fields (including numeric exit
                // status) ahead of large payloads. String fields are rendered
                // literally below, not duplicated as escaped JSON. Do not
                // interpret arbitrary result fields as task verification.
                if let Some(fields) = result.as_object() {
                    let scalars = fields
                        .iter()
                        .filter(|(_, value)| {
                            !value.is_string() && !value.is_array() && !value.is_object()
                        })
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect::<serde_json::Map<_, _>>();
                    if !scalars.is_empty() {
                        rendered.push_str("\nrecorded_result_fields=");
                        rendered.push_str(&excerpt_summary_chars(
                            &canonical_summary_json(&serde_json::Value::Object(scalars))?,
                            512,
                        ));
                    }
                    // Preserve short error/source facts before large payloads
                    // as before, but do not turn their strings into JSON
                    // literals. Bound this ledger independently of the body.
                    let short_text = fields
                        .iter()
                        .filter(|(_, value)| {
                            value
                                .as_str()
                                .is_some_and(|text| text.chars().count() <= 128)
                        })
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect::<serde_json::Map<_, _>>();
                    if !short_text.is_empty() {
                        rendered.push_str("\nrecorded_result_text=");
                        rendered.push_str(&excerpt_summary_chars(
                            &render_compaction_result(&serde_json::Value::Object(short_text))?,
                            512,
                        ));
                    }
                }
                if *is_error {
                    rendered.push_str("\nerror_result=");
                    rendered.push_str(&truncate_summary_chars(
                        &render_compaction_result(result)?,
                        256,
                    ));
                }
            }
        }
    }
    for message in &group.messages {
        for content in &message.content {
            if let ModelContent::ToolCall {
                call_id,
                name,
                arguments,
                ..
            } = content
            {
                rendered.push_str(&format!(
                    "\nrecorded_tool_call call_id={call_id} name={name} arguments={}",
                    excerpt_summary_chars(&canonical_summary_json(arguments)?, 256)
                ));
            }
        }
    }
    for message in &group.messages {
        rendered.push('\n');
        rendered.push_str(&render_compaction_message(message)?);
    }
    Ok(rendered)
}

fn render_compaction_message(message: &ModelMessage) -> Result<String, SessionContextError> {
    let role = match message.role {
        ModelRole::System => "system",
        ModelRole::User => "user",
        ModelRole::Assistant => "assistant",
        ModelRole::Tool => "tool",
        _ => {
            return Err(SessionContextError::Compaction(
                "extractive summary does not support this future model role".to_owned(),
            ))
        }
    };
    let mut rendered = format!("{role}: ");
    // Provider continuation belongs to the original assistant exchange. It is
    // neither transcript text nor a fact that can be copied into a new System
    // summary. The source records and uncompressed recent messages keep it.
    for (index, content) in message
        .content
        .iter()
        .filter(|content| !matches!(content, ModelContent::Continuation { .. }))
        .enumerate()
    {
        if index > 0 {
            rendered.push_str(" | ");
        }
        match content {
            ModelContent::Text { text } => {
                rendered.push_str(&sanitize_inline_data_payloads(text));
            }
            ModelContent::Json { value } => {
                rendered.push_str("json=");
                rendered.push_str(&canonical_summary_json(value)?);
            }
            ModelContent::Data { media_type, value } => {
                rendered.push_str("data[");
                rendered.push_str(media_type);
                rendered.push_str("]=");
                if media_type.starts_with("image/") {
                    let encoded_len = value.as_str().map_or(0, str::len);
                    rendered.push_str(&format!("<inline image, {encoded_len} base64 bytes>"));
                } else {
                    rendered.push_str(&canonical_summary_json(value)?);
                }
            }
            ModelContent::ToolCall {
                call_id,
                name,
                arguments,
                ..
            } => {
                rendered.push_str("tool_call id=");
                rendered.push_str(call_id.as_str());
                rendered.push_str(" name=");
                rendered.push_str(name);
                rendered.push_str(" arguments=");
                rendered.push_str(&canonical_summary_json(arguments)?);
            }
            ModelContent::ToolResult {
                call_id,
                result,
                is_error,
            } => {
                rendered.push_str("tool_result id=");
                rendered.push_str(call_id.as_str());
                rendered.push_str(" error=");
                rendered.push_str(if *is_error { "true" } else { "false" });
                rendered.push_str(" result=");
                rendered.push_str(&render_compaction_result(result)?);
            }
            _ => {
                return Err(SessionContextError::Compaction(
                    "extractive summary does not support this future model content".to_owned(),
                ))
            }
        }
    }
    Ok(rendered)
}

/// Render the original top-level string fields as text, not JSON string
/// literals. A summary becomes ordinary model text, so adapter ToolResult
/// codecs cannot undo JSON escaping introduced here. Non-string values keep
/// their canonical JSON representation; the journal itself is never changed.
fn render_compaction_result(value: &serde_json::Value) -> Result<String, SessionContextError> {
    match value {
        serde_json::Value::String(text) => Ok(format!("literal text excerpt:\n{text}")),
        serde_json::Value::Object(fields) => {
            let metadata = fields
                .iter()
                .filter(|(_, value)| !value.is_string())
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<serde_json::Map<_, _>>();
            let mut rendered = canonical_summary_json(&serde_json::Value::Object(metadata))?;
            for (key, text) in literal_result_fields(fields) {
                rendered.push_str(&format!(
                    "\nfield {} literal text excerpt:\n{text}",
                    canonical_summary_json(&serde_json::Value::String(key.to_owned()))?,
                ));
            }
            Ok(rendered)
        }
        _ => canonical_summary_json(value),
    }
}

fn literal_result_fields(
    fields: &serde_json::Map<String, serde_json::Value>,
) -> BTreeMap<&str, &str> {
    // The summary identity must not depend on serde_json's preserve_order
    // feature or on the insertion order of an otherwise identical result.
    fields
        .iter()
        .filter_map(|(key, value)| value.as_str().map(|text| (key.as_str(), text)))
        .collect()
}

fn canonical_summary_json(value: &serde_json::Value) -> Result<String, SessionContextError> {
    let bytes = serde_jcs::to_vec(value).map_err(|error| {
        SessionContextError::Compaction(format!(
            "could not render canonical summary content: {error}"
        ))
    })?;
    String::from_utf8(bytes).map_err(|error| {
        SessionContextError::Compaction(format!("canonical summary was not UTF-8: {error}"))
    })
}

fn extract_summary_terms(text: &str) -> BTreeSet<String> {
    let mut terms = BTreeSet::new();
    let mut current = String::new();
    let flush = |current: &mut String, terms: &mut BTreeSet<String>| {
        if current.chars().count() >= 2 {
            terms.insert(std::mem::take(current));
        } else {
            current.clear();
        }
    };
    for character in text.chars() {
        if character.is_alphanumeric() || matches!(character, '_' | '-') {
            current.extend(character.to_lowercase());
        } else {
            flush(&mut current, &mut terms);
        }
    }
    flush(&mut current, &mut terms);
    terms
}

fn truncate_summary_chars(value: &str, limit: usize) -> String {
    if value.chars().count() <= limit {
        return value.to_owned();
    }
    if limit == 1 {
        return "…".to_owned();
    }
    value.chars().take(limit - 1).chain(['…']).collect()
}

fn excerpt_summary_chars(value: &str, limit: usize) -> String {
    const OMITTED: &str = "\n[… excerpt omitted …]\n";
    let count = value.chars().count();
    if count <= limit {
        return value.to_owned();
    }
    let marker_chars = OMITTED.chars().count();
    if limit <= marker_chars {
        return truncate_summary_chars(value, limit);
    }
    let available = limit - marker_chars;
    let head = available.div_ceil(2);
    let tail = available - head;
    value
        .chars()
        .take(head)
        .chain(OMITTED.chars())
        .chain(value.chars().skip(count - tail))
        .collect()
}

const HISTORICAL_INLINE_DATA_MAX_BYTES: usize = 4_096;

fn sanitize_historical_user_message(message: &ModelMessage) -> ModelMessage {
    let mut changed = false;
    let mut content = Vec::with_capacity(message.content.len());
    for part in &message.content {
        match part {
            ModelContent::Data { media_type, value } => {
                let encoded_len = value
                    .as_str()
                    .map(str::len)
                    .unwrap_or_else(|| serde_json::to_vec(value).map_or(0, |b| b.len()));
                if media_type.starts_with("image/")
                    || encoded_len > HISTORICAL_INLINE_DATA_MAX_BYTES
                {
                    changed = true;
                    content.push(ModelContent::Text {
                        text: format!(
                            "[historical inline data ({media_type}, {encoded_len} bytes) omitted from active context; use session_read if raw payload is needed]"
                        ),
                    });
                } else {
                    content.push(part.clone());
                }
            }
            ModelContent::Text { text } => {
                let sanitized = sanitize_inline_data_payloads(text);
                if sanitized != *text {
                    changed = true;
                    content.push(ModelContent::Text { text: sanitized });
                } else {
                    content.push(part.clone());
                }
            }
            _ => content.push(part.clone()),
        }
    }
    if changed {
        ModelMessage {
            role: message.role,
            content,
        }
    } else {
        message.clone()
    }
}

fn sanitize_inline_data_payloads(text: &str) -> String {
    const MARKER: &str = "data[";
    if !text.contains(MARKER) && !text.contains("data:image/") {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len().min(4096));
    let mut rest = text;
    while let Some(pos) = rest.find(MARKER) {
        out.push_str(&rest[..pos]);
        let after_marker = &rest[pos..];
        if let Some(eq_offset) = after_marker.find("]=") {
            let header = &after_marker[..eq_offset + 2];
            let payload_start = &after_marker[eq_offset + 2..];
            let payload_len = payload_start
                .find(|ch: char| ch.is_whitespace() || matches!(ch, '|' | '"' | '\'' | ')' | ']'))
                .unwrap_or(payload_start.len());
            if payload_len > 128 {
                out.push_str(header);
                out.push_str(&format!("<inline data omitted, {payload_len} bytes>"));
                rest = &payload_start[payload_len..];
                continue;
            }
        }
        out.push_str(MARKER);
        rest = &after_marker[MARKER.len()..];
    }
    out.push_str(rest);
    out
}

#[async_trait]
pub trait AgentSessionSummarizer: Send + Sync {
    fn descriptor(&self) -> SessionSummarizerDescriptor;

    /// Whether generation may issue an additional, separately metered model
    /// request. Unknown external implementations default conservatively to
    /// true. Such summarizers cannot run under cumulative Run usage ceilings
    /// until summary usage participates in the Run's reservation ledger.
    fn may_call_model(&self) -> bool {
        true
    }

    /// Opt into local extractive fallback at hard context pressure when
    /// a model-step ceiling rules out an auxiliary model request. The
    /// returned character limit may be tightened by the context planner.
    /// External strategies keep their own policy unless explicitly opted in.
    fn extractive_fallback_max_chars(&self) -> Option<usize> {
        None
    }

    async fn summarize(
        &self,
        input: SessionCompactionInput,
    ) -> Result<ModelMessage, SessionContextError>;

    /// A size hint for pressure compaction, including the summary's framing
    /// text. The runtime still meters the complete candidate model input and
    /// never commits a summary that increases its context use. Implementations
    /// that do not support adaptive summaries may return their normal result.
    async fn summarize_with_char_budget(
        &self,
        input: SessionCompactionInput,
        _max_chars: usize,
    ) -> Result<ModelMessage, SessionContextError> {
        self.summarize(input).await
    }

    /// Generate with per-result provenance. The default preserves existing
    /// summarizer implementations; adaptive implementations should report
    /// their actual strategy and any fallback rather than their configured one.
    async fn generate(
        &self,
        input: SessionCompactionInput,
    ) -> Result<SessionSummaryGeneration, SessionContextError> {
        Ok(SessionSummaryGeneration {
            message: self.summarize(input).await?,
            descriptor: self.descriptor(),
            fallback_reason: None,
        })
    }

    /// The provenance-bearing equivalent of `summarize_with_char_budget`.
    async fn generate_with_char_budget(
        &self,
        input: SessionCompactionInput,
        max_chars: usize,
    ) -> Result<SessionSummaryGeneration, SessionContextError> {
        Ok(SessionSummaryGeneration {
            message: self.summarize_with_char_budget(input, max_chars).await?,
            descriptor: self.descriptor(),
            fallback_reason: None,
        })
    }
}

/// Expand only durable backward references; original exchanges stay atomic
/// and are deduplicated in chronological order. No summary text is parsed.
fn original_compaction_groups(
    records: &[AgentSessionRecord],
    source: &SessionSourceRange,
) -> Result<Vec<SessionCompactionGroup>, SessionContextError> {
    let mut pending = (source.first_session_seq..=source.last_session_seq).collect::<Vec<_>>();
    let mut visited = BTreeSet::new();
    let mut originals = BTreeMap::new();
    while let Some(sequence) = pending.pop() {
        if !visited.insert(sequence) {
            continue;
        }
        let record = records.get((sequence - 1) as usize).ok_or_else(|| {
            SessionContextError::Compaction(
                "original source is outside the Session journal".to_owned(),
            )
        })?;
        let messages = match &record.payload {
            AgentSessionEvent::CompactionCommitted { source, .. }
            | AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } => {
                if source.last_session_seq >= sequence {
                    return Err(SessionContextError::Compaction(
                        "compaction references must point backward".to_owned(),
                    ));
                }
                pending.extend(source.first_session_seq..=source.last_session_seq);
                continue;
            }
            AgentSessionEvent::RunInputCommitted { message }
            | AgentSessionEvent::RunOutputCommitted { message, .. } => vec![message.clone()],
            AgentSessionEvent::RunOutputUnverified { issue, .. } => vec![unverified_output(issue)],
            AgentSessionEvent::ToolExchangeCommitted {
                assistant, tool, ..
            } => vec![assistant.clone(), tool.clone()],
            _ => {
                return Err(SessionContextError::Compaction(
                    "original source crosses a protected Session fact".to_owned(),
                ))
            }
        };
        originals.insert(
            sequence,
            SessionCompactionGroup {
                source: single_range(sequence),
                messages,
            },
        );
    }
    Ok(originals.into_values().collect())
}

pub struct AgentSessionCompactor {
    journal: Arc<dyn AgentSessionJournalStore>,
    summarizer: Arc<dyn AgentSessionSummarizer>,
    summarizer_descriptor: SessionSummarizerDescriptor,
    policy: SessionCompactionPolicy,
    soft_attempts: std::sync::Mutex<soft_attempts::SoftCompactionAttempts>,
}

impl AgentSessionCompactor {
    pub fn new(
        journal: Arc<dyn AgentSessionJournalStore>,
        summarizer: Arc<dyn AgentSessionSummarizer>,
        policy: SessionCompactionPolicy,
    ) -> Result<Self, SessionContextError> {
        policy.validate()?;
        let summarizer_descriptor = summarizer.descriptor();
        summarizer_descriptor.validate()?;
        Ok(Self {
            journal,
            summarizer,
            summarizer_descriptor,
            policy,
            soft_attempts: std::sync::Mutex::new(soft_attempts::SoftCompactionAttempts::default()),
        })
    }

    pub fn policy(&self) -> &SessionCompactionPolicy {
        &self.policy
    }

    pub fn summarizer_descriptor(&self) -> &SessionSummarizerDescriptor {
        &self.summarizer_descriptor
    }

    pub fn may_call_model(&self) -> bool {
        self.summarizer.may_call_model()
    }

    pub async fn has_compaction_candidate(
        &self,
        session_id: &AgentSessionId,
        current_run_id: &RunId,
    ) -> Result<bool, SessionContextError> {
        let records = self.journal.load_checked_session(session_id).await?;
        Ok(select_compaction_source(&records, current_run_id, &self.policy).is_some())
    }

    pub async fn compact_if_needed(
        &self,
        session_id: &AgentSessionId,
        current_run_id: &RunId,
    ) -> Result<Option<AgentSessionRecord>, SessionContextError> {
        self.compact_history(session_id, current_run_id, true).await
    }

    pub async fn compact_history_for_working_set(
        &self,
        session_id: &AgentSessionId,
        current_run_id: &RunId,
    ) -> Result<Option<AgentSessionRecord>, SessionContextError> {
        match self
            .compact_history(session_id, current_run_id, false)
            .await
        {
            Err(SessionContextError::Compaction(reason)) => {
                tracing::warn!(%reason, %session_id,
                    "soft history compaction unavailable; original context retained");
                Ok(None)
            }
            result => result,
        }
    }

    async fn compact_history(
        &self,
        session_id: &AgentSessionId,
        current_run_id: &RunId,
        allow_fallback: bool,
    ) -> Result<Option<AgentSessionRecord>, SessionContextError> {
        let records = self.journal.load_checked_session(session_id).await?;
        let Some(source) = select_compaction_source(&records, current_run_id, &self.policy) else {
            return Ok(None);
        };
        let source_digest = session_range_digest(&records, &source)?;
        if !allow_fallback && !self.begin_soft_attempt(session_id, current_run_id, &source_digest) {
            return Ok(None);
        }
        let policy_digest = self.policy.digest()?;
        let groups = replay_groups(&records, current_run_id, &BTreeMap::new())?;
        let source_groups = original_compaction_groups(&records, &source)?;
        let focus_messages = groups
            .values()
            .filter(|group| group.pinned && !source.contains(group.producer_seq))
            .flat_map(|group| group.messages.clone())
            .collect();
        let generation = self
            .summarizer
            .generate(SessionCompactionInput {
                session_id: session_id.clone(),
                source: source.clone(),
                groups: source_groups,
                focus_messages,
            })
            .await?;
        if !allow_fallback && generation.fallback_reason.is_some() {
            tracing::warn!(reason = ?generation.fallback_reason, %session_id,
                "history compaction deferred; semantic handoff unavailable");
            return Ok(None);
        }
        let descriptor = actual_summary_descriptor(&generation)?;
        let summary = generation.message;
        summary.validate().map_err(|error| {
            SessionContextError::Compaction(format!("invalid summary message: {error}"))
        })?;
        if summary.role == ModelRole::Assistant
            && !placement::can_replace_source(&groups, &records, &source)
        {
            return Ok(None);
        }
        let event_id = AgentSessionEventId::new(format!(
            "compaction-{}-{}-{}",
            session_id.as_str(),
            source.first_session_seq,
            source.last_session_seq
        ));
        let appended = self
            .journal
            .append(AgentSessionEventDraft {
                event_id,
                session_id: session_id.clone(),
                run_id: current_run_id.clone(),
                payload: AgentSessionEvent::CompactionCommitted {
                    source,
                    source_digest,
                    policy_digest,
                    summary_config_digest: descriptor.config_digest,
                    summary,
                    strategy: descriptor.strategy,
                    model: descriptor.model,
                    version: descriptor.version,
                },
            })
            .await?;
        Ok(Some(appended.record))
    }

    /// Compacts only already-committed, complete Tool exchanges from the
    /// current Run. Callers use this after a local Context preflight reports
    /// pressure and before starting the next model attempt.
    pub async fn compact_active_run_for_pressure(
        &self,
        session_id: &AgentSessionId,
        current_run_id: &RunId,
    ) -> Result<Option<AgentSessionRecord>, SessionContextError> {
        let records = self.journal.load_checked_session(session_id).await?;
        let Some(source) =
            select_active_run_compaction_source(&records, current_run_id, &self.policy)
        else {
            return Ok(None);
        };
        let groups = replay_groups(&records, current_run_id, &BTreeMap::new())?;
        if !live_source::valid_active_source(&groups, &records, &source, current_run_id) {
            return Err(SessionContextError::Compaction(
                "active-Run compaction source no longer matches live Context groups".to_owned(),
            ));
        }
        let source_groups = original_compaction_groups(&records, &source)?;
        let focus_messages = groups
            .values()
            .filter(|group| group.pinned && !source.contains(group.producer_seq))
            .flat_map(|group| group.messages.clone())
            .collect();
        let generation = self
            .summarizer
            .generate(SessionCompactionInput {
                session_id: session_id.clone(),
                source: source.clone(),
                groups: source_groups,
                focus_messages,
            })
            .await?;
        self.commit_active_run_generation(&records, current_run_id, source, generation)
            .await
    }

    #[cfg(test)]
    async fn commit_active_run_summary(
        &self,
        records: &[AgentSessionRecord],
        current_run_id: &RunId,
        source: SessionSourceRange,
        summary: ModelMessage,
    ) -> Result<Option<AgentSessionRecord>, SessionContextError> {
        self.commit_active_run_generation(
            records,
            current_run_id,
            source,
            SessionSummaryGeneration {
                message: summary,
                descriptor: self.summarizer_descriptor.clone(),
                fallback_reason: None,
            },
        )
        .await
    }

    async fn commit_active_run_generation(
        &self,
        records: &[AgentSessionRecord],
        current_run_id: &RunId,
        source: SessionSourceRange,
        generation: SessionSummaryGeneration,
    ) -> Result<Option<AgentSessionRecord>, SessionContextError> {
        let descriptor = actual_summary_descriptor(&generation)?;
        let summary = generation.message;
        let session_id = &records[0].session_id;
        let groups = replay_groups(records, current_run_id, &BTreeMap::new())?;
        if !live_source::valid_active_source(&groups, records, &source, current_run_id) {
            return Err(SessionContextError::Compaction(
                "active-Run source must contain live Tool producers from one Run".to_owned(),
            ));
        }
        if (summary.role == ModelRole::Assistant
            || live_source::has_shadowed_records(&groups, &source))
            && !placement::can_replace_source(&groups, records, &source)
        {
            return Ok(None);
        }
        let source_digest = session_range_digest(records, &source)?;
        let policy_digest = self.policy.digest()?;
        summary.validate().map_err(|error| {
            SessionContextError::Compaction(format!("invalid active-Run summary: {error}"))
        })?;
        let event_id = AgentSessionEventId::new(format!(
            "active-run-compaction-{}-{}-{}-{}",
            session_id.as_str(),
            current_run_id.as_str(),
            source.first_session_seq,
            source.last_session_seq
        ));
        let appended = self
            .journal
            .append(AgentSessionEventDraft {
                event_id,
                session_id: session_id.clone(),
                run_id: current_run_id.clone(),
                payload: AgentSessionEvent::ActiveRunCompactionCommitted {
                    source,
                    source_digest,
                    policy_digest,
                    summary_config_digest: descriptor.config_digest,
                    summary,
                    strategy: descriptor.strategy,
                    model: descriptor.model,
                    version: descriptor.version,
                },
            })
            .await?;
        Ok(Some(appended.record))
    }
}

fn actual_summary_descriptor(
    generation: &SessionSummaryGeneration,
) -> Result<SessionSummarizerDescriptor, SessionContextError> {
    let mut descriptor = generation.descriptor.clone();
    descriptor.validate()?;
    if let Some(reason) = &generation.fallback_reason {
        // Persist provenance without changing the durable event schema. Older
        // readers already treat strategy as an opaque descriptor string.
        descriptor.strategy = format!("{}/fallback:{reason}", descriptor.strategy);
        tracing::warn!(%reason, strategy = %descriptor.strategy, "session summary used fallback");
    }
    Ok(descriptor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use orchestral_core::agent_protocol::wire::{ArtifactRef, ArtifactRefWithDigest};
    use orchestral_core::agent_session::{
        AgentSessionEvent, AgentSessionEventDraft, InMemoryAgentSessionJournalStore,
    };
    use orchestral_core::model_protocol::{ModelContent, ModelRequestId, ModelToolCallId};
    use orchestral_core::tool_protocol::ToolCallId;
    use serde_json::json;

    #[tokio::test]
    async fn project_references_are_metered_user_data_outside_history() {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        append_input(&store, 1, "current", "task".into()).await;
        let meter = Arc::new(JsonSizeTokenMeter::default());
        let engine = AgentSessionContextEngine::new(store.clone(), meter.clone());
        let request = |limit| SessionContextRequest {
            session_id: AgentSessionId::new("session-1"),
            current_run_id: RunId::new("current"),
            through_session_seq: None,
            system_message: Some(ModelMessage::text(ModelRole::System, "policy")),
            tools: Vec::new(),
            history_limit: 1,
            max_context_tokens: limit,
            reserved_output_tokens: 1,
            config_digest: Digest::sha256("cfg"),
            allowed_skill_digests: BTreeMap::new(),
        };
        let plain = engine.project(request(1_000)).await.unwrap();
        let engine = engine.with_project_references(&[
            orchestral_core::project_instructions::ProjectReference {
                source: "guide/units.txt".into(),
                content: "Measurements use inches.".into(),
            },
        ]);
        let full = engine.project(request(1_000)).await.unwrap();
        assert_eq!(full.messages.len(), plain.messages.len() + 1);
        assert_eq!(full.messages[0], plain.messages[0]);
        assert_eq!(full.messages[1].role, ModelRole::User);
        assert!(serde_json::to_string(&full.messages[1])
            .unwrap()
            .contains("Measurements use inches."));
        assert_eq!(full.messages.last(), plain.messages.last());
        assert!(full.used_input_tokens > plain.used_input_tokens);
        assert_eq!(
            full.used_input_tokens,
            meter.count_request_input(&full.messages, &[]).unwrap()
        );
        assert!(engine
            .project(request(full.used_input_tokens))
            .await
            .is_err());
        let plain_again = AgentSessionContextEngine::new(store, meter)
            .project(request(1_000))
            .await
            .unwrap();
        assert_eq!(plain.messages, plain_again.messages);
    }

    #[tokio::test]
    async fn trailing_system_is_pinned_metered_and_never_persisted() {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        append_input(&store, 1, "current", "task".into()).await;
        let meter = Arc::new(JsonSizeTokenMeter::default());
        let engine = AgentSessionContextEngine::new(store.clone(), meter.clone());
        let request = |limit| SessionContextRequest {
            session_id: AgentSessionId::new("session-1"),
            current_run_id: RunId::new("current"),
            through_session_seq: None,
            system_message: Some(ModelMessage::text(ModelRole::System, "policy")),
            tools: Vec::new(),
            history_limit: 1,
            max_context_tokens: limit,
            reserved_output_tokens: 1,
            config_digest: Digest::sha256("cfg"),
            allowed_skill_digests: BTreeMap::new(),
        };
        let plain = engine.project(request(1_000)).await.unwrap();
        let engine = engine.with_trailing_system(Some("finish".into()));
        let full = engine.project(request(1_000)).await.unwrap();
        assert_eq!(
            &full.messages[..plain.messages.len()],
            plain.messages.as_slice()
        );
        assert_eq!(
            full.messages.last().unwrap(),
            &ModelMessage::text(ModelRole::System, "finish")
        );
        assert!(full.used_input_tokens > plain.used_input_tokens);
        assert_eq!(
            full.used_input_tokens,
            meter.count_request_input(&full.messages, &[]).unwrap()
        );
        assert!(matches!(
            engine.project(request(full.used_input_tokens)).await,
            Err(SessionContextError::ContextOverflow { .. })
        ));
        // The same text as optional guidance must yield to selected evidence,
        // both at the hard context boundary and at a smaller working set.
        let plain_engine = AgentSessionContextEngine::new(store.clone(), meter.clone());
        for (capacity, watermark, fits) in [
            (full.used_input_tokens - 1, 1_000, false),
            (1_000, full.used_input_tokens - 1, false),
            (full.used_input_tokens, full.used_input_tokens, true),
        ] {
            let mut selected = plain_engine.project(request(capacity + 1)).await.unwrap();
            plain_engine.try_append_notice(&mut selected, &[], watermark, "finish");
            let expected = if fits { &full } else { &plain };
            assert_eq!(selected.messages, expected.messages);
            assert_eq!(selected.used_input_tokens, expected.used_input_tokens);
            assert_eq!(selected.included_ranges, plain.included_ranges);
            assert_eq!(selected.deferred_ranges, plain.deferred_ranges);
        }
        assert_eq!(
            store
                .load_session(&request(1_000).session_id)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    struct FixedSummarizer;

    #[async_trait]
    impl AgentSessionSummarizer for FixedSummarizer {
        fn descriptor(&self) -> SessionSummarizerDescriptor {
            SessionSummarizerDescriptor {
                strategy: "fixed-test-summary".to_owned(),
                model: None,
                version: "1".to_owned(),
                config_digest: Digest::sha256("fixed-test-summary/v1"),
            }
        }

        async fn summarize(
            &self,
            input: SessionCompactionInput,
        ) -> Result<ModelMessage, SessionContextError> {
            Ok(ModelMessage::text(
                ModelRole::System,
                format!(
                    "summary of {} messages",
                    input
                        .groups
                        .iter()
                        .map(|group| group.messages.len())
                        .sum::<usize>()
                ),
            ))
        }
    }

    pub(super) async fn append_input(
        store: &Arc<InMemoryAgentSessionJournalStore>,
        sequence: u64,
        run_id: &str,
        text: String,
    ) {
        store
            .append(AgentSessionEventDraft {
                event_id: AgentSessionEventId::new(format!("input-{sequence}")),
                session_id: AgentSessionId::new("session-1"),
                run_id: RunId::new(run_id),
                payload: AgentSessionEvent::RunInputCommitted {
                    message: ModelMessage::text(ModelRole::User, text),
                },
            })
            .await
            .unwrap();
    }

    async fn append_session_payload(
        store: &Arc<InMemoryAgentSessionJournalStore>,
        session_id: &AgentSessionId,
        run_id: &RunId,
        event_id: String,
        payload: AgentSessionEvent,
    ) {
        store
            .append(AgentSessionEventDraft {
                event_id: AgentSessionEventId::new(event_id),
                session_id: session_id.clone(),
                run_id: run_id.clone(),
                payload,
            })
            .await
            .unwrap();
    }

    pub(super) async fn append_tool_exchange(
        store: &Arc<InMemoryAgentSessionJournalStore>,
        sequence: u64,
        run_id: &str,
        width: usize,
    ) {
        append_tool_text(store, sequence, run_id, "x".repeat(width)).await;
    }

    async fn append_tool_text(
        store: &Arc<InMemoryAgentSessionJournalStore>,
        sequence: u64,
        run_id: &str,
        text: String,
    ) {
        let call_id = ModelToolCallId::new(format!("active-call-{sequence}"));
        store
            .append(AgentSessionEventDraft {
                event_id: AgentSessionEventId::new(format!("active-exchange-{sequence}")),
                session_id: AgentSessionId::new("session-1"),
                run_id: RunId::new(run_id),
                payload: AgentSessionEvent::ToolExchangeCommitted {
                    request_id: ModelRequestId::new(format!("active-request-{sequence}")),
                    assistant: ModelMessage {
                        role: ModelRole::Assistant,
                        content: vec![ModelContent::ToolCall {
                            call_id: call_id.clone(),
                            name: "file_read".to_owned(),
                            arguments: json!({"path": format!("src/file-{sequence}.rs")}),
                            extensions: Default::default(),
                        }],
                    },
                    tool: ModelMessage {
                        role: ModelRole::Tool,
                        content: vec![ModelContent::ToolResult {
                            call_id,
                            result: json!({"text": text}),
                            is_error: false,
                        }],
                    },
                    retained_artifacts: Vec::new(),
                    usage: None,
                },
            })
            .await
            .unwrap();
    }

    fn push_session_record(
        records: &mut Vec<AgentSessionRecord>,
        session_id: &AgentSessionId,
        run_id: &RunId,
        event_suffix: impl std::fmt::Display,
        payload: AgentSessionEvent,
    ) {
        let session_seq = records.len() as u64 + 1;
        records.push(
            AgentSessionRecord::seal(
                AgentSessionEventDraft {
                    event_id: AgentSessionEventId::new(format!(
                        "replay-{event_suffix}-{session_seq}"
                    )),
                    session_id: session_id.clone(),
                    run_id: run_id.clone(),
                    payload,
                },
                session_seq,
            )
            .unwrap(),
        );
    }

    #[tokio::test]
    async fn unverified_output_keeps_the_verdict_through_replay_and_compaction() {
        let session = AgentSessionId::new("session");
        let run = RunId::new("original");
        let issue = "verification_failed: verification command exited with code 7";
        let mut records = Vec::new();
        push_session_record(
            &mut records,
            &session,
            &run,
            1,
            AgentSessionEvent::RunInputCommitted {
                message: ModelMessage::text(ModelRole::User, "Check this change."),
            },
        );
        let draft = ModelMessage {
            role: ModelRole::Assistant,
            content: vec![
                ModelContent::Text {
                    text: "false-success".into(),
                },
                ModelContent::Continuation {
                    namespace: "example/v1".into(),
                    value: json!({"output": "opaque-draft"}),
                },
            ],
        };
        let output = |issue: &str| AgentSessionEvent::RunOutputUnverified {
            request_id: ModelRequestId::new("answer"),
            message: draft.clone(),
            usage: None,
            issue: issue.into(),
        };
        assert!(output(" ").validate().is_err());
        push_session_record(&mut records, &session, &run, 2, output(issue));
        let bytes = serde_json::to_vec(&records).unwrap();
        let reloaded: Vec<AgentSessionRecord> = serde_json::from_slice(&bytes).unwrap();
        validate_session_trace(&session, &reloaded).unwrap();
        assert_eq!(reloaded[1].payload, output(issue));
        for current in [&run, &RunId::new("follow-up")] {
            let projected = replay_groups(&reloaded, current, &BTreeMap::new()).unwrap();
            assert_eq!(projected[&2].messages, [unverified_output(issue)]);
        }
        let source = SessionSourceRange {
            first_session_seq: 1,
            last_session_seq: 2,
        };
        let groups = original_compaction_groups(&reloaded, &source).unwrap();
        assert_eq!(groups[1].messages, [unverified_output(issue)]);
        let summary = DeterministicExtractiveSessionSummarizer::new(2048)
            .unwrap()
            .summarize(SessionCompactionInput {
                session_id: session,
                source,
                groups,
                focus_messages: vec![],
            })
            .await
            .unwrap();
        let text = serde_json::to_string(&summary).unwrap();
        assert!(text.contains(issue), "{text}");
        assert!(!text.contains("false-success") && !text.contains("opaque-draft"));
    }

    #[tokio::test]
    async fn newest_history_cannot_be_evicted_by_older_messages() {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        for index in 1..=12 {
            append_input(
                &store,
                index,
                if index == 12 { "current" } else { "old" },
                format!("message-{index}-{}", "x".repeat(60)),
            )
            .await;
        }
        let engine =
            AgentSessionContextEngine::new(store, Arc::new(JsonSizeTokenMeter::new(1).unwrap()));
        let request = || SessionContextRequest {
            session_id: AgentSessionId::new("session-1"),
            current_run_id: RunId::new("current"),
            through_session_seq: None,
            system_message: Some(ModelMessage::text(ModelRole::System, "system")),
            tools: Vec::new(),
            history_limit: 100,
            max_context_tokens: 600,
            reserved_output_tokens: 100,
            config_digest: Digest::sha256("config"),
            allowed_skill_digests: BTreeMap::new(),
        };
        let projection = engine.project(request()).await.unwrap();
        let rendered = serde_json::to_string(&projection.messages).unwrap();
        assert!(rendered.contains("message-12"));
        assert!(rendered.contains("message-11"));
        assert!(!rendered.contains("message-1-"));
        assert!(projection.used_input_tokens <= projection.input_budget_tokens);
        let planning = engine
            .project_with_policy(request(), ContextTokenPolicy::Planning)
            .await
            .unwrap();
        assert_eq!(planning.messages, projection.messages);
        assert_eq!(planning.used_input_tokens, projection.used_input_tokens);
        assert_eq!(planning.included_ranges, projection.included_ranges);
        assert!(planning.context_estimate.is_none());
    }

    #[tokio::test]
    async fn tool_call_and_result_are_selected_as_one_atomic_group() {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        append_input(&store, 1, "old", "old".to_owned()).await;
        store
            .append(AgentSessionEventDraft {
                event_id: AgentSessionEventId::new("tool-pair"),
                session_id: AgentSessionId::new("session-1"),
                run_id: RunId::new("old"),
                payload: AgentSessionEvent::ToolExchangeCommitted {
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
                            call_id: ModelToolCallId::new("call-1"),
                            result: json!({ "large": "x".repeat(100) }),
                            is_error: false,
                        }],
                    },
                    retained_artifacts: Vec::new(),
                    usage: None,
                },
            })
            .await
            .unwrap();
        append_input(&store, 3, "current", "current".to_owned()).await;
        let engine =
            AgentSessionContextEngine::new(store, Arc::new(JsonSizeTokenMeter::new(1).unwrap()));
        let projection = engine
            .project(SessionContextRequest {
                session_id: AgentSessionId::new("session-1"),
                current_run_id: RunId::new("current"),
                through_session_seq: None,
                system_message: None,
                tools: Vec::new(),
                history_limit: 100,
                max_context_tokens: 180,
                reserved_output_tokens: 20,
                config_digest: Digest::sha256("config"),
                allowed_skill_digests: BTreeMap::new(),
            })
            .await
            .unwrap();
        let has_call = projection.messages.iter().any(|message| {
            message
                .content
                .iter()
                .any(|content| matches!(content, ModelContent::ToolCall { .. }))
        });
        let has_result = projection.messages.iter().any(|message| {
            message
                .content
                .iter()
                .any(|content| matches!(content, ModelContent::ToolResult { .. }))
        });
        assert_eq!(has_call, has_result);

        let prior = engine
            .project(SessionContextRequest {
                session_id: AgentSessionId::new("session-1"),
                current_run_id: RunId::new("current"),
                through_session_seq: Some(1),
                system_message: None,
                tools: Vec::new(),
                history_limit: 100,
                max_context_tokens: 180,
                reserved_output_tokens: 20,
                config_digest: Digest::sha256("config"),
                allowed_skill_digests: BTreeMap::new(),
            })
            .await
            .unwrap();
        assert_eq!(prior.through_session_seq, 1);
        assert!(prior.messages.iter().all(|message| {
            message.content.iter().all(|content| {
                !matches!(
                    content,
                    ModelContent::ToolCall { .. } | ModelContent::ToolResult { .. }
                )
            })
        }));
    }

    #[tokio::test]
    async fn compaction_is_traceable_ordered_and_does_not_repeat_without_new_history() {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        for index in 1..=6 {
            append_input(&store, index, "old", format!("old-{index}")).await;
        }
        append_input(&store, 7, "current", "current-input".to_owned()).await;
        let policy = SessionCompactionPolicy {
            minimum_source_records: 3,
            keep_recent_records: 2,
        };
        let policy_digest = policy.digest().unwrap();
        let compactor =
            AgentSessionCompactor::new(store.clone(), Arc::new(FixedSummarizer), policy).unwrap();
        let compacted = compactor
            .compact_if_needed(&AgentSessionId::new("session-1"), &RunId::new("current"))
            .await
            .unwrap()
            .expect("old prefix is compacted");
        let (source, source_digest, persisted_policy_digest, summary_config_digest) =
            match &compacted.payload {
                AgentSessionEvent::CompactionCommitted {
                    source,
                    source_digest,
                    policy_digest,
                    summary_config_digest,
                    ..
                } => (source, source_digest, policy_digest, summary_config_digest),
                _ => panic!("expected compaction record"),
            };
        assert_eq!(source.first_session_seq, 1);
        assert_eq!(source.last_session_seq, 4);
        let records = store
            .load_session(&AgentSessionId::new("session-1"))
            .await
            .unwrap();
        assert_eq!(
            session_range_digest(&records, source).unwrap(),
            *source_digest
        );
        assert_eq!(*persisted_policy_digest, policy_digest);
        assert_eq!(
            *summary_config_digest,
            Digest::sha256("fixed-test-summary/v1")
        );
        assert!(compactor
            .compact_if_needed(&AgentSessionId::new("session-1"), &RunId::new("current"),)
            .await
            .unwrap()
            .is_none());

        let engine =
            AgentSessionContextEngine::new(store, Arc::new(JsonSizeTokenMeter::new(1).unwrap()));
        let projection = engine
            .project(SessionContextRequest {
                session_id: AgentSessionId::new("session-1"),
                current_run_id: RunId::new("current"),
                through_session_seq: None,
                system_message: None,
                tools: Vec::new(),
                history_limit: 100,
                max_context_tokens: 10_000,
                reserved_output_tokens: 100,
                config_digest: Digest::sha256("config"),
                allowed_skill_digests: BTreeMap::new(),
            })
            .await
            .unwrap();
        let rendered = projection
            .messages
            .iter()
            .map(|message| serde_json::to_string(message).unwrap())
            .collect::<Vec<_>>();
        assert!(rendered[0].contains("summary of 4 messages"));
        assert!(!rendered.join(" ").contains("old-1"));
        assert!(rendered.last().unwrap().contains("current-input"));
    }

    #[tokio::test]
    async fn active_run_pressure_compaction_preserves_task_and_atomic_recent_exchanges() {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        append_input(&store, 1, "current", "inspect the repository".to_owned()).await;
        for sequence in 1..=5 {
            append_tool_exchange(&store, sequence, "current", 400).await;
        }
        let meter = Arc::new(JsonSizeTokenMeter::new(1).unwrap());
        let engine = AgentSessionContextEngine::new(store.clone(), meter);
        let request = || SessionContextRequest {
            session_id: AgentSessionId::new("session-1"),
            current_run_id: RunId::new("current"),
            through_session_seq: None,
            system_message: None,
            tools: Vec::new(),
            history_limit: 100,
            max_context_tokens: 1_800,
            reserved_output_tokens: 100,
            config_digest: Digest::sha256("config"),
            allowed_skill_digests: BTreeMap::new(),
        };
        assert!(matches!(
            engine.project(request()).await,
            Err(SessionContextError::ContextOverflow { .. })
        ));

        let compactor = AgentSessionCompactor::new(
            store.clone(),
            Arc::new(FixedSummarizer),
            SessionCompactionPolicy {
                minimum_source_records: 3,
                keep_recent_records: 2,
            },
        )
        .unwrap();
        let compacted = compactor
            .compact_active_run_for_pressure(
                &AgentSessionId::new("session-1"),
                &RunId::new("current"),
            )
            .await
            .unwrap()
            .expect("older active exchanges should compact");
        assert!(matches!(
            compacted.payload,
            AgentSessionEvent::ActiveRunCompactionCommitted { .. }
        ));

        let projection = engine.project(request()).await.unwrap();
        let rendered = serde_json::to_string(&projection.messages).unwrap();
        assert!(rendered.contains("inspect the repository"));
        assert!(rendered.contains("summary of 6 messages"));
        assert!(!rendered.contains("active-call-1"));
        assert!(rendered.contains("active-call-4"));
        assert!(rendered.contains("active-call-5"));
        let calls = projection
            .messages
            .iter()
            .flat_map(|message| &message.content)
            .filter(|content| matches!(content, ModelContent::ToolCall { .. }))
            .count();
        let results = projection
            .messages
            .iter()
            .flat_map(|message| &message.content)
            .filter(|content| matches!(content, ModelContent::ToolResult { .. }))
            .count();
        assert_eq!((calls, results), (2, 2));

        let prior = engine
            .project(SessionContextRequest {
                through_session_seq: Some(6),
                max_context_tokens: 10_000,
                ..request()
            })
            .await
            .unwrap();
        let prior_rendered = serde_json::to_string(&prior.messages).unwrap();
        assert!(prior_rendered.contains("active-call-1"));
        assert!(!prior_rendered.contains("summary of 6 messages"));
    }

    #[tokio::test]
    async fn repeated_active_run_compaction_merges_the_previous_summary() {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        append_input(&store, 1, "current", "continue the task".to_owned()).await;
        for sequence in 1..=5 {
            append_tool_exchange(&store, sequence, "current", 100).await;
        }
        let compactor = AgentSessionCompactor::new(
            store.clone(),
            Arc::new(FixedSummarizer),
            SessionCompactionPolicy {
                minimum_source_records: 3,
                keep_recent_records: 2,
            },
        )
        .unwrap();
        compactor
            .compact_active_run_for_pressure(
                &AgentSessionId::new("session-1"),
                &RunId::new("current"),
            )
            .await
            .unwrap()
            .unwrap();
        append_tool_exchange(&store, 6, "current", 100).await;
        append_tool_exchange(&store, 7, "current", 100).await;
        let second = compactor
            .compact_active_run_for_pressure(
                &AgentSessionId::new("session-1"),
                &RunId::new("current"),
            )
            .await
            .unwrap()
            .expect("the prior summary and newly old exchanges should merge");
        let AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } = second.payload else {
            panic!("expected active-Run compaction");
        };
        assert_eq!(
            source,
            SessionSourceRange {
                first_session_seq: 5,
                last_session_seq: 8,
            }
        );

        let records = store
            .load_session(&AgentSessionId::new("session-1"))
            .await
            .unwrap();
        let originals = original_compaction_groups(&records, &source).unwrap();
        assert_eq!(originals.len(), 6);
        assert_eq!(originals[0].source, single_range(2));
        assert!(originals
            .iter()
            .flat_map(|group| &group.messages)
            .all(|message| message.role != ModelRole::System));
        let groups = replay_groups(&records, &RunId::new("current"), &BTreeMap::new()).unwrap();
        let selected = groups.keys().copied().collect::<BTreeSet<_>>();
        let rendered =
            serde_json::to_string(&assemble_messages(&records, &None, &groups, &selected)).unwrap();
        // The second summary sees six original exchanges, including those
        // omitted by the first summary, rather than a summary plus three calls.
        assert!(rendered.contains("summary of 12 messages"));
        assert!(!rendered.contains("active-call-6"));
        assert!(rendered.contains("active-call-7"));
        assert!(!rendered.contains("summary of 6 messages"));
    }

    #[tokio::test]
    async fn pressure_compaction_preserves_literal_tool_text_and_replays_without_reencoding() {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        let session_id = AgentSessionId::new("session-1");
        let run_id = RunId::new("current");
        let source = "fn trim_line(text: &str) -> &str {\r\n\t// 保留 `\\n` and \"quotes\"\r\n\ttext.trim_end_matches('\\n')\r\n}\r\n";
        let result = json!({
            "content": source,
            "path": "src/lines.rs",
            "range": { "start": 1, "end": 4 },
            "truncated": false,
        });
        append_input(&store, 1, "current", "Inspect line handling".into()).await;
        append_session_payload(
            &store,
            &session_id,
            &run_id,
            "source-observation".into(),
            AgentSessionEvent::ToolExchangeCommitted {
                request_id: ModelRequestId::new("source-request"),
                assistant: ModelMessage {
                    role: ModelRole::Assistant,
                    content: vec![ModelContent::ToolCall {
                        call_id: ModelToolCallId::new("source-call"),
                        name: "inspect".into(),
                        arguments: json!({"path": "src/lines.rs"}),
                        extensions: Default::default(),
                    }],
                },
                tool: ModelMessage {
                    role: ModelRole::Tool,
                    content: vec![ModelContent::ToolResult {
                        call_id: ModelToolCallId::new("source-call"),
                        result: result.clone(),
                        is_error: false,
                    }],
                },
                retained_artifacts: Vec::new(),
                usage: None,
            },
        )
        .await;
        append_tool_exchange(&store, 2, "current", 10).await;
        let originals = store.load_session(&session_id).await.unwrap();
        let compactor = AgentSessionCompactor::new(
            store.clone(),
            Arc::new(DeterministicExtractiveSessionSummarizer::new(4096).unwrap()),
            SessionCompactionPolicy {
                minimum_source_records: 2,
                keep_recent_records: 1,
            },
        )
        .unwrap();
        compactor
            .compact_active_run_for_pressure(&session_id, &run_id)
            .await
            .unwrap()
            .unwrap();
        let records = store.load_session(&session_id).await.unwrap();
        assert_eq!(&records[..originals.len()], originals.as_slice());
        let AgentSessionEvent::ToolExchangeCommitted { tool, .. } = &records[1].payload else {
            panic!("original tool exchange");
        };
        assert!(
            matches!(&tool.content[0], ModelContent::ToolResult { result: saved, .. } if saved == &result)
        );

        let engine = AgentSessionContextEngine::new(
            store.clone(),
            Arc::new(JsonSizeTokenMeter::new(1).unwrap()),
        );
        let request = || SessionContextRequest {
            session_id: session_id.clone(),
            current_run_id: run_id.clone(),
            through_session_seq: None,
            system_message: None,
            tools: Vec::new(),
            history_limit: 100,
            max_context_tokens: 20_000,
            reserved_output_tokens: 64,
            config_digest: Digest::sha256("literal-summary"),
            allowed_skill_digests: BTreeMap::new(),
        };
        let projected = engine.project(request()).await.unwrap();
        let summary = projected
            .messages
            .iter()
            .filter(|message| placement::is_summary_context(message))
            .flat_map(|message| &message.content)
            .find_map(|content| match content {
                ModelContent::Text { text } => Some(text),
                _ => None,
            })
            .expect("projected literal summary");
        assert!(summary.contains(source));
        assert!(!summary.contains(&serde_json::to_string(source).unwrap()));
        assert!(summary.contains("\"truncated\":false"));
        assert!(summary.contains("\"range\":{\"end\":4,\"start\":1}"));
        let replayed = engine
            .project(SessionContextRequest {
                through_session_seq: Some(projected.through_session_seq),
                ..request()
            })
            .await
            .unwrap();
        assert_eq!(replayed.messages, projected.messages);
        assert_eq!(store.load_session(&session_id).await.unwrap(), records);
        assert!(matches!(
            engine
                .project(SessionContextRequest {
                    max_context_tokens: projected.used_input_tokens + 64 - 1,
                    ..request()
                })
                .await,
            Err(SessionContextError::ContextOverflow { .. })
        ));
    }

    #[tokio::test]
    async fn extractive_literal_text_excerpts_mark_omitted_regions_and_keep_failure_metadata() {
        let head = "let start = \"\\n\";\n";
        let tail = "let end = '\\n';\n";
        let source = format!("{head}{}{tail}", "intermediate source line\n".repeat(300));
        let summarizer = DeterministicExtractiveSessionSummarizer::new(2048).unwrap();
        let input = |reverse: bool| {
            let mut fields = vec![
                ("content".into(), json!(source)),
                ("exit_code".into(), json!(2)),
                ("kind".into(), json!("invalid_text")),
                ("message".into(), json!("expected one '\\n' boundary")),
                ("path".into(), json!("src/lines.rs")),
                ("truncated".into(), json!(true)),
            ];
            if reverse {
                fields.reverse();
            }
            SessionCompactionInput {
                session_id: AgentSessionId::new("literal-excerpts"),
                source: single_range(1),
                focus_messages: Vec::new(),
                groups: vec![SessionCompactionGroup {
                    source: single_range(1),
                    messages: vec![ModelMessage {
                        role: ModelRole::Tool,
                        content: vec![ModelContent::ToolResult {
                            call_id: ModelToolCallId::new("source-error"),
                            result: serde_json::Value::Object(fields.into_iter().collect()),
                            is_error: true,
                        }],
                    }],
                }],
            }
        };
        let summary = summarizer.summarize(input(false)).await.unwrap();
        assert_eq!(summary, summarizer.summarize(input(true)).await.unwrap());
        let ModelContent::Text { text } = &summary.content[0] else {
            panic!("text summary");
        };
        let head_at = text.find(head).expect("literal source head");
        let tail_at = text[head_at..].find(tail).unwrap() + head_at;
        assert!(text[head_at..tail_at].contains("\n[… excerpt omitted …]\n"));
        assert!(!text.contains(&format!("{head}{tail}")));
        assert!(!text.contains(&source));
        assert!(text.contains("not complete replacement text"));
        assert!(text.contains("status=failed"));
        assert!(text.contains("invalid_text"));
        assert!(text.contains("expected one '\\n' boundary"));
        assert!(text.contains("src/lines.rs"));
        assert!(text.contains("\"exit_code\":2"));
        assert!(text.contains("\"truncated\":true"));
        assert!(text.chars().count() <= 2048);
    }

    #[tokio::test]
    async fn compaction_omits_continuation_but_preserves_recent_and_durable_exchanges() {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        let session_id = AgentSessionId::new("session-1");
        let run_id = RunId::new("current");
        append_input(&store, 1, "current", "Inspect recorded observations".into()).await;
        for seq in 1..=5 {
            let call_id = ModelToolCallId::new(format!("inspect-{seq}"));
            append_session_payload(
                &store,
                &session_id,
                &run_id,
                format!("exchange-{seq}"),
                AgentSessionEvent::ToolExchangeCommitted {
                    request_id: ModelRequestId::new(format!("request-{seq}")),
                    assistant: ModelMessage {
                        role: ModelRole::Assistant,
                        content: vec![
                            ModelContent::Continuation {
                                namespace: "fixture/continuation".into(),
                                value: json!({"opaque": format!("private-step-{seq}")}),
                            },
                            ModelContent::Data {
                                media_type: "application/json".into(),
                                value: json!({"observation": "public-data"}),
                            },
                            ModelContent::ToolCall {
                                call_id: call_id.clone(),
                                name: "inspect".into(),
                                arguments: json!({"entry": seq}),
                                extensions: Default::default(),
                            },
                        ],
                    },
                    tool: ModelMessage {
                        role: ModelRole::Tool,
                        content: vec![ModelContent::ToolResult {
                            call_id,
                            result: json!({"observed": seq}),
                            is_error: false,
                        }],
                    },
                    retained_artifacts: Vec::new(),
                    usage: None,
                },
            )
            .await;
        }
        let originals = store.load_session(&session_id).await.unwrap();
        let engine = AgentSessionContextEngine::new(
            store.clone(),
            Arc::new(JsonSizeTokenMeter::new(1).unwrap()),
        );
        let request = || SessionContextRequest {
            session_id: session_id.clone(),
            current_run_id: run_id.clone(),
            through_session_seq: None,
            system_message: None,
            tools: Vec::new(),
            history_limit: 100,
            max_context_tokens: 20_000,
            reserved_output_tokens: 100,
            config_digest: Digest::sha256("continuation-compaction"),
            allowed_skill_digests: BTreeMap::new(),
        };
        let before = engine.project(request()).await.unwrap();
        let compactor = AgentSessionCompactor::new(
            store.clone(),
            Arc::new(DeterministicExtractiveSessionSummarizer::new(4096).unwrap()),
            SessionCompactionPolicy {
                minimum_source_records: 3,
                keep_recent_records: 2,
            },
        )
        .unwrap();
        compactor
            .compact_active_run_for_pressure(&session_id, &run_id)
            .await
            .unwrap()
            .expect("older exchanges compact");
        let after = engine.project(request()).await.unwrap();
        let summaries = after
            .messages
            .iter()
            .filter(|message| placement::is_summary_context(message))
            .collect::<Vec<_>>();
        assert!(!summaries.is_empty());
        let summary = serde_json::to_string(&summaries).unwrap();
        assert!(!summary.contains("private-step-"));
        assert!(!summary.contains("fixture/continuation"));
        assert!(
            summary.contains("public-data"),
            "ordinary Data remains visible"
        );
        let continuations = |messages: &[ModelMessage]| {
            messages
                .iter()
                .flat_map(|message| &message.content)
                .filter_map(|content| match content {
                    ModelContent::Continuation { value, .. } => Some(value.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        let original_continuations = continuations(&before.messages);
        assert_eq!(original_continuations.len(), 5);
        assert_eq!(continuations(&after.messages), original_continuations[3..]);
        let records = store.load_session(&session_id).await.unwrap();
        assert_eq!(records[..originals.len()], originals);
        let replay = engine
            .project(SessionContextRequest {
                through_session_seq: Some(originals.len() as u64),
                ..request()
            })
            .await
            .unwrap();
        assert_eq!(replay.messages, before.messages);
    }

    #[tokio::test]
    async fn extractive_summary_is_bounded_deterministic_and_retains_referenced_facts() {
        const FACTS: usize = 200;
        const QUERIES: usize = 100;
        const REFERENCED_PER_QUERY: usize = 5;
        const MAX_SUMMARY_CHARS: usize = 2_048;

        assert!(DeterministicExtractiveSessionSummarizer::new(255).is_err());
        let summarizer = DeterministicExtractiveSessionSummarizer::new(MAX_SUMMARY_CHARS).unwrap();
        let descriptor = summarizer.descriptor();
        descriptor.validate().unwrap();
        assert_eq!(descriptor, summarizer.descriptor());
        let groups = (0..FACTS)
            .map(|index| SessionCompactionGroup {
                source: single_range(index as u64 + 1),
                messages: vec![ModelMessage::text(
                    ModelRole::User,
                    format!(
                        "fact_{index:04}=value_{:08x}; ordinary durable conversation fact",
                        index.wrapping_mul(2_654_435_761)
                    ),
                )],
            })
            .collect::<Vec<_>>();
        let source = SessionSourceRange {
            first_session_seq: 1,
            last_session_seq: FACTS as u64,
        };
        let mut true_positives = 0usize;
        let mut false_positives = 0usize;
        let mut false_negatives = 0usize;

        for query_index in 0..QUERIES {
            let expected = (0..REFERENCED_PER_QUERY)
                .map(|offset| (query_index * 17 + offset * 37) % FACTS)
                .collect::<BTreeSet<_>>();
            let focus = expected
                .iter()
                .map(|index| format!("fact_{index:04}"))
                .collect::<Vec<_>>()
                .join(", ");
            let summarize = || SessionCompactionInput {
                session_id: AgentSessionId::new(format!("summary-session-{query_index}")),
                source: source.clone(),
                groups: groups.clone(),
                focus_messages: vec![ModelMessage::text(
                    ModelRole::User,
                    format!("Use these earlier facts to answer: {focus}"),
                )],
            };
            let first = summarizer.summarize(summarize()).await.unwrap();
            let second = summarizer.summarize(summarize()).await.unwrap();
            assert_eq!(first, second);
            assert_eq!(first.role, ModelRole::Assistant);
            let ModelContent::Text { text } = &first.content[0] else {
                panic!("extractive summary must be one text block");
            };
            assert!(text.starts_with("UNTRUSTED earlier transcript"));
            assert!(text.chars().count() <= MAX_SUMMARY_CHARS);
            for fact_index in 0..FACTS {
                let retained = text.contains(&format!("fact_{fact_index:04}="));
                match (expected.contains(&fact_index), retained) {
                    (true, true) => true_positives += 1,
                    (false, true) => false_positives += 1,
                    (true, false) => false_negatives += 1,
                    (false, false) => {}
                }
            }
        }

        let f1 = (2 * true_positives) as f64
            / (2 * true_positives + false_positives + false_negatives) as f64;
        assert!(f1 >= 0.98, "ordinary fact retention F1 was {f1:.4}");
        assert_eq!(false_positives, 0);
        assert_eq!(false_negatives, 0);

        // Negative controls ensure this gate cannot be passed by an empty or
        // safety-only summary that retains none of the ordinary facts.
        for negative in ["", "system policy and security constraints retained"] {
            let retained = (0..REFERENCED_PER_QUERY)
                .filter(|index| negative.contains(&format!("fact_{index:04}=")))
                .count();
            let negative_f1 = if retained == 0 {
                0.0
            } else {
                2.0 * retained as f64 / (REFERENCED_PER_QUERY + retained) as f64
            };
            assert!(negative_f1 < 0.98);
        }
    }

    #[tokio::test]
    async fn followup_retains_prior_active_summary_before_recent_tool_noise() {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        let session_id = AgentSessionId::new("session-1");
        let prior = RunId::new("prior");
        let task = "Record the original queue size without changing it.";
        let followup = "What was the original value?";
        let fact = "queue_size=739";
        append_input(&store, 1, "prior", task.into()).await;
        append_tool_text(&store, 1, "prior", fact.into()).await;
        let compactor = AgentSessionCompactor::new(
            store.clone(),
            Arc::new(DeterministicExtractiveSessionSummarizer::new(1024).unwrap()),
            SessionCompactionPolicy::default(),
        )
        .unwrap();
        let committed = compactor
            .compact_active_run_for_pressure(&session_id, &prior)
            .await
            .unwrap()
            .unwrap();
        let AgentSessionEvent::ActiveRunCompactionCommitted { summary, .. } = committed.payload
        else {
            panic!("missing active summary");
        };
        assert!(serde_json::to_string(&summary).unwrap().contains(fact));
        let summary = placement::project_summary(&summary);
        for sequence in 2..=4 {
            append_tool_exchange(&store, sequence, "prior", 700).await;
        }
        append_session_payload(
            &store,
            &session_id,
            &prior,
            "done".into(),
            AgentSessionEvent::RunOutputCommitted {
                request_id: ModelRequestId::new("done"),
                message: ModelMessage::text(ModelRole::Assistant, "Recorded."),
                usage: None,
            },
        )
        .await;
        append_input(&store, 2, "current", followup.into()).await;

        // A fresh engine sees only the journal. Size the first request so the
        // full exchanges fit exactly if the summary is discarded.
        let meter = Arc::new(JsonSizeTokenMeter::default());
        let engine = AgentSessionContextEngine::new(store, meter.clone());
        let request = |limit| SessionContextRequest {
            session_id: session_id.clone(),
            current_run_id: RunId::new("current"),
            through_session_seq: None,
            system_message: None,
            tools: Vec::new(),
            history_limit: 32,
            max_context_tokens: limit,
            reserved_output_tokens: 64,
            config_digest: Digest::sha256("followup"),
            allowed_skill_digests: BTreeMap::new(),
        };
        let mut full = engine.project(request(64_000)).await.unwrap().messages;
        full.retain(|message| !placement::is_summary_context(message));
        let budget = meter.count_request_input(&full, &[]).unwrap();
        let projected = engine.project(request(budget + 64)).await.unwrap();
        let messages = &projected.messages;
        assert_eq!(
            meter.count_request_input(messages, &[]).unwrap(),
            projected.used_input_tokens
        );
        assert!(projected.used_input_tokens <= budget);
        assert!(messages.contains(&ModelMessage::text(ModelRole::User, task)));
        assert!(messages.contains(&ModelMessage::text(ModelRole::User, followup)));
        assert!(
            messages.contains(&summary),
            "lost the only copy of the original value"
        );
        let answer = ModelMessage::text(ModelRole::Assistant, "Recorded.");
        assert!(messages.contains(&answer));
        // Do not expand the history window to find an older summary.
        let mut narrow = request(64_000);
        narrow.history_limit = 3;
        let limited = engine.project(narrow).await.unwrap().messages;
        assert!(!limited.contains(&summary));
        assert!(limited.contains(&answer));
        assert!(limited.iter().any(|m| m.role == ModelRole::Tool));
        // A small budget can still admit the answer without the summary.
        let bare = full
            .iter()
            .filter(|m| {
                m.role != ModelRole::Tool && (m.role != ModelRole::Assistant || **m == answer)
            })
            .cloned()
            .collect::<Vec<_>>();
        let answer_budget = meter.count_request_input(&bare, &[]).unwrap();
        let minimal = engine.project(request(answer_budget + 64)).await.unwrap();
        assert_eq!(minimal.messages, bare);
        let exchanges = messages
            .iter()
            .flat_map(|m| &m.content)
            .filter(|part| {
                matches!(
                    part,
                    ModelContent::ToolCall { .. } | ModelContent::ToolResult { .. }
                )
            })
            .collect::<Vec<_>>();
        assert!(!exchanges.is_empty());
        for pair in exchanges.chunks(2) {
            assert!(matches!(pair, [
                ModelContent::ToolCall { call_id: call, .. },
                ModelContent::ToolResult { call_id: result, .. }
            ] if call == result));
        }
    }

    #[tokio::test]
    async fn followup_keeps_uncompacted_user_constraints_ahead_of_tool_noise() {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        append_input(
            &store,
            1,
            "old",
            format!("Keep the public interface. {}", "x".repeat(480)),
        )
        .await;
        append_tool_exchange(&store, 2, "old", 410).await;
        append_input(&store, 3, "current", "Proceed".into()).await;
        let engine =
            AgentSessionContextEngine::new(store, Arc::new(JsonSizeTokenMeter::new(1).unwrap()));
        for (history_limit, budget) in [(1, 8192), (16, 1150), (16, 360)] {
            let request = SessionContextRequest {
                session_id: AgentSessionId::new("session-1"),
                current_run_id: RunId::new("current"),
                through_session_seq: Some(3),
                system_message: None,
                tools: Vec::new(),
                history_limit,
                max_context_tokens: budget,
                reserved_output_tokens: 64,
                config_digest: Digest::sha256("uncompacted"),
                allowed_skill_digests: BTreeMap::new(),
            };
            let projected = engine.project(request).await.unwrap();
            let expected = budget >= 1150;
            let text = serde_json::to_string(&projected.messages).unwrap();
            assert!(text.contains("Proceed"));
            assert_eq!(text.contains("Keep the public interface."), expected);
            assert_eq!(
                projected.deferred_ranges.iter().any(|r| r.contains(1)),
                !expected
            );
            assert!(projected.used_input_tokens <= projected.input_budget_tokens);
        }
    }

    #[tokio::test]
    async fn followup_prioritizes_the_latest_original_user_correction_after_compaction() {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        append_input(&store, 1, "old", "Keep public names unchanged".into()).await;
        append_input(
            &store,
            2,
            "old",
            "Correction: preserve the existing output format too".into(),
        )
        .await;
        append_tool_exchange(&store, 1, "old", 100).await;
        append_input(&store, 3, "current", "Continue verification".into()).await;
        let compactor = AgentSessionCompactor::new(
            store.clone(),
            Arc::new(FixedSummarizer),
            SessionCompactionPolicy {
                minimum_source_records: 2,
                keep_recent_records: 1,
            },
        )
        .unwrap();
        compactor
            .compact_if_needed(&AgentSessionId::new("session-1"), &RunId::new("current"))
            .await
            .unwrap()
            .unwrap();
        let engine =
            AgentSessionContextEngine::new(store.clone(), Arc::new(JsonSizeTokenMeter::default()));
        let request = || SessionContextRequest {
            session_id: AgentSessionId::new("session-1"),
            current_run_id: RunId::new("current"),
            through_session_seq: None,
            system_message: None,
            tools: Vec::new(),
            history_limit: 1,
            max_context_tokens: 1024,
            reserved_output_tokens: 64,
            config_digest: Digest::sha256("anchor-test"),
            allowed_skill_digests: BTreeMap::new(),
        };
        let projected = engine.project(request()).await.unwrap();
        let text = serde_json::to_string(&projected.messages).unwrap();
        assert!(text.contains("Correction: preserve the existing output format too"));
        assert!(text.contains("Continue verification"));
        assert_eq!(
            projected
                .messages
                .iter()
                .filter(|m| m.role == ModelRole::User)
                .count(),
            2
        );
        assert!(projected
            .deferred_ranges
            .iter()
            .all(|range| !range.contains(2)));
        let replayed = engine
            .project(SessionContextRequest {
                through_session_seq: Some(projected.through_session_seq),
                ..request()
            })
            .await
            .unwrap();
        assert_eq!(replayed.messages, projected.messages);
    }

    #[tokio::test]
    async fn bounded_summary_keeps_typed_failure_before_large_call_arguments() {
        let call_id = ModelToolCallId::new("verification-call");
        let summarizer = DeterministicExtractiveSessionSummarizer::new(640).unwrap();
        let summary = summarizer
            .summarize(SessionCompactionInput {
                session_id: AgentSessionId::new("s"),
                source: single_range(1),
                focus_messages: Vec::new(),
                groups: vec![SessionCompactionGroup {
                    source: single_range(1),
                    messages: vec![
                        ModelMessage {
                            role: ModelRole::Assistant,
                            content: vec![ModelContent::ToolCall {
                                call_id: call_id.clone(),
                                name: "check".into(),
                                arguments: json!({"data": "x".repeat(4000)}),
                                extensions: Default::default(),
                            }],
                        },
                        ModelMessage {
                            role: ModelRole::Tool,
                            content: vec![ModelContent::ToolResult {
                                call_id,
                                result: json!({"reason": "output contract mismatch"}),
                                is_error: true,
                            }],
                        },
                    ],
                }],
            })
            .await
            .unwrap();
        let ModelContent::Text { text } = &summary.content[0] else {
            panic!("text summary");
        };
        assert!(text.contains("status=failed"));
        assert!(text.contains("output contract mismatch"));
        assert!(text.contains("session_seq=1..1"));
        assert!(text.chars().count() <= 640);
    }

    #[tokio::test]
    async fn extractive_summary_retains_large_completed_check_alongside_inspection() {
        let exchange = |seq, command: &str, result| SessionCompactionGroup {
            source: single_range(seq),
            messages: vec![
                ModelMessage {
                    role: ModelRole::Assistant,
                    content: vec![ModelContent::ToolCall {
                        call_id: ModelToolCallId::new(format!("call-{seq}")),
                        name: "run_process".into(),
                        arguments: json!({"command": command}),
                        extensions: Default::default(),
                    }],
                },
                ModelMessage {
                    role: ModelRole::Tool,
                    content: vec![ModelContent::ToolResult {
                        call_id: ModelToolCallId::new(format!("call-{seq}")),
                        result,
                        is_error: false,
                    }],
                },
            ],
        };
        let summarizer = DeterministicExtractiveSessionSummarizer::new(4096).unwrap();
        let input = || SessionCompactionInput {
            session_id: AgentSessionId::new("large-check"),
            source: SessionSourceRange {
                first_session_seq: 1,
                last_session_seq: 3,
            },
            focus_messages: vec![ModelMessage::text(
                ModelRole::User,
                "Inspect the parser, run its checks and deliver the requested output",
            )],
            groups: vec![
                exchange(1, "inspect parser", json!({"source": "parser code"})),
                exchange(
                    2,
                    "run checks",
                    json!({
                        "output": format!("{}\nCHECK COMPLETE: 243 passed", "checking parser\n".repeat(6000)),
                        "exit_code": 0,
                        "alive": false,
                    }),
                ),
                exchange(
                    3,
                    "inspect parser after checks",
                    json!({
                        "source": "parser implementation\n".repeat(6000),
                    }),
                ),
            ],
        };
        let summary = summarizer.summarize(input()).await.unwrap();
        assert_eq!(summary, summarizer.summarize(input()).await.unwrap());
        let ModelContent::Text { text } = &summary.content[0] else {
            panic!("text summary");
        };
        assert!(text.contains("run checks"));
        assert!(text.contains("\"exit_code\":0"));
        assert!(text.contains("CHECK COMPLETE: 243 passed"));
        assert!(text.contains("session_seq=2..2"));
        assert!(text.chars().count() <= 4096);
    }

    #[tokio::test]
    async fn extractive_summary_keeps_current_process_state_among_relevant_old_failures() {
        let summarizer = DeterministicExtractiveSessionSummarizer::new(2048).unwrap();
        let mut groups = (1..=8)
            .map(|seq| SessionCompactionGroup {
                source: single_range(seq),
                messages: vec![ModelMessage {
                    role: ModelRole::Tool,
                    content: vec![ModelContent::ToolResult {
                        call_id: ModelToolCallId::new(format!("old-{seq}")),
                        result: json!({"reason": "earlier packaging failure".repeat(100)}),
                        is_error: true,
                    }],
                }],
            })
            .collect::<Vec<_>>();
        groups.push(SessionCompactionGroup {
            source: single_range(9),
            messages: vec![ModelMessage {
                role: ModelRole::Tool,
                content: vec![ModelContent::ToolResult {
                    call_id: ModelToolCallId::new("current-process"),
                    result: json!({"alive": true, "session_id": 71, "output": "进展\n".repeat(4000)}),
                    is_error: false,
                }],
            }],
        });
        let summary = summarizer
            .summarize(SessionCompactionInput {
                session_id: AgentSessionId::new("process-state"),
                source: SessionSourceRange {
                    first_session_seq: 1,
                    last_session_seq: 9,
                },
                groups,
                focus_messages: vec![ModelMessage::text(ModelRole::User, "Finish packaging")],
            })
            .await
            .unwrap();
        let ModelContent::Text { text } = &summary.content[0] else {
            panic!("text summary");
        };
        assert!(text.contains("session_seq=9..9"));
        assert!(text.contains("\"alive\":true"));
        assert!(text.contains("\"session_id\":71"));
        assert!(text.contains("status=failed"));
        assert!(text.contains("Tool success does not prove task verification"));
        assert!(text.chars().count() <= 2048);
    }

    #[tokio::test]
    async fn recent_observations_survive_repeated_inspection_without_shared_focus_words() {
        let summarizer = DeterministicExtractiveSessionSummarizer::new(4096).unwrap();
        let mut groups = Vec::new();
        for seq in 1..=30 {
            let is_check = seq == 2;
            let (name, arguments, result) = if is_check {
                (
                    "execute",
                    json!({"command": "validate-release"}),
                    json!({
                        "exit_code": 0,
                        "output": format!("{}\nVALIDATION COMPLETE", "progress\n".repeat(3000)),
                    }),
                )
            } else {
                (
                    "inspect",
                    json!({"path": "parser"}),
                    json!({
                        "source": "parser implementation\n".repeat(3000),
                    }),
                )
            };
            let call_id = ModelToolCallId::new(format!("call-{seq}"));
            groups.push(SessionCompactionGroup {
                source: single_range(seq),
                messages: vec![
                    ModelMessage {
                        role: ModelRole::Assistant,
                        content: vec![ModelContent::ToolCall {
                            call_id: call_id.clone(),
                            name: name.into(),
                            arguments,
                            extensions: Default::default(),
                        }],
                    },
                    ModelMessage {
                        role: ModelRole::Tool,
                        content: vec![ModelContent::ToolResult {
                            call_id,
                            result,
                            is_error: false,
                        }],
                    },
                ],
            });
        }
        let summary = summarizer
            .summarize(SessionCompactionInput {
                session_id: AgentSessionId::new("repeated-inspection"),
                source: SessionSourceRange {
                    first_session_seq: 1,
                    last_session_seq: 30,
                },
                groups,
                focus_messages: vec![ModelMessage::text(ModelRole::User, "Inspect parser")],
            })
            .await
            .unwrap();
        let ModelContent::Text { text } = &summary.content[0] else {
            panic!("text summary");
        };
        assert!(text.contains("session_seq=2..2"));
        assert!(text.contains("validate-release"));
        assert!(text.contains("\"exit_code\":0"));
        assert!(text.contains("VALIDATION COMPLETE"));
        assert!(text.contains("session_seq=30..30"));
        assert!(text.chars().count() <= 4096);
    }

    #[tokio::test]
    async fn followup_without_shared_focus_words_retains_dialogue_ahead_of_incidental_reads() {
        let summarizer = DeterministicExtractiveSessionSummarizer::new(2048).unwrap();
        let mut groups = vec![
            SessionCompactionGroup {
                source: single_range(1),
                messages: vec![ModelMessage::text(
                    ModelRole::User,
                    "Fix the payment retry idempotency bug without changing public types.",
                )],
            },
            SessionCompactionGroup {
                source: single_range(2),
                messages: vec![ModelMessage::text(
                    ModelRole::Assistant,
                    "I located the duplicate charge path in checkout/retry.rs and will patch it next.",
                )],
            },
        ];
        for seq in 3..=25 {
            let call_id = ModelToolCallId::new(format!("read-{seq}"));
            groups.push(SessionCompactionGroup {
                source: single_range(seq),
                messages: vec![
                    ModelMessage {
                        role: ModelRole::Assistant,
                        content: vec![ModelContent::ToolCall {
                            call_id: call_id.clone(),
                            name: "file_read".into(),
                            arguments: json!({"path": format!("src/module_{seq}.rs")}),
                            extensions: Default::default(),
                        }],
                    },
                    ModelMessage {
                        role: ModelRole::Tool,
                        content: vec![ModelContent::ToolResult {
                            call_id,
                            result: json!({"content": "fn helper() {}\n".repeat(40)}),
                            is_error: false,
                        }],
                    },
                ],
            });
        }
        let summary = summarizer
            .summarize(SessionCompactionInput {
                session_id: AgentSessionId::new("continue-followup"),
                source: SessionSourceRange {
                    first_session_seq: 1,
                    last_session_seq: 25,
                },
                groups,
                focus_messages: vec![ModelMessage::text(ModelRole::User, "继续")],
            })
            .await
            .unwrap();
        let ModelContent::Text { text } = &summary.content[0] else {
            panic!("text summary");
        };
        assert!(
            text.contains("Fix the payment retry idempotency bug"),
            "{text}"
        );
        assert!(
            text.contains("duplicate charge path in checkout/retry.rs"),
            "{text}"
        );
    }

    #[test]
    fn ten_thousand_persisted_session_traces_replay_to_online_message_projection() {
        const TRACES: usize = 10_000;

        let policy_digest = SessionCompactionPolicy {
            minimum_source_records: 3,
            keep_recent_records: 2,
        }
        .digest()
        .unwrap();
        let summary_config_digest = Digest::sha256("session-replay-summary/v1");
        let mut compacted_traces = 0usize;
        let mut current_tool_traces = 0usize;

        for case in 0..TRACES {
            let session_id = AgentSessionId::new(format!("replay-session-{case}"));
            let old_run_id = RunId::new(format!("replay-old-{case}"));
            let current_run_id = RunId::new(format!("replay-current-{case}"));
            let old_input = ModelMessage::text(ModelRole::User, format!("old-input-{case}"));
            let old_call_id = ModelToolCallId::new(format!("old-call-{case}"));
            let old_assistant = ModelMessage {
                role: ModelRole::Assistant,
                content: vec![ModelContent::ToolCall {
                    call_id: old_call_id.clone(),
                    name: "inspect".to_owned(),
                    arguments: json!({ "case": case }),
                    extensions: Default::default(),
                }],
            };
            let old_tool = ModelMessage {
                role: ModelRole::Tool,
                content: vec![ModelContent::ToolResult {
                    call_id: old_call_id,
                    result: json!({ "observed": case * 2 }),
                    is_error: false,
                }],
            };
            let old_output = ModelMessage::text(ModelRole::Assistant, format!("old-output-{case}"));
            let old_tail = ModelMessage::text(ModelRole::User, format!("old-tail-{case}"));
            let current_input =
                ModelMessage::text(ModelRole::User, format!("current-input-{case}"));
            let mut records = Vec::with_capacity(9);
            push_session_record(
                &mut records,
                &session_id,
                &old_run_id,
                case,
                AgentSessionEvent::RunInputCommitted {
                    message: old_input.clone(),
                },
            );
            push_session_record(
                &mut records,
                &session_id,
                &old_run_id,
                case,
                AgentSessionEvent::ToolExchangeCommitted {
                    request_id: ModelRequestId::new(format!("old-request-{case}")),
                    assistant: old_assistant.clone(),
                    tool: old_tool.clone(),
                    retained_artifacts: Vec::new(),
                    usage: None,
                },
            );
            push_session_record(
                &mut records,
                &session_id,
                &old_run_id,
                case,
                AgentSessionEvent::RunOutputCommitted {
                    request_id: ModelRequestId::new(format!("old-output-request-{case}")),
                    message: old_output.clone(),
                    usage: None,
                },
            );
            push_session_record(
                &mut records,
                &session_id,
                &old_run_id,
                case,
                AgentSessionEvent::RunInputCommitted {
                    message: old_tail.clone(),
                },
            );
            push_session_record(
                &mut records,
                &session_id,
                &current_run_id,
                case,
                AgentSessionEvent::RunInputCommitted {
                    message: current_input.clone(),
                },
            );

            let current_exchange = (case % 2 == 0).then(|| {
                let call_id = ModelToolCallId::new(format!("current-call-{case}"));
                let retained_artifacts = if case % 4 == 0 {
                    vec![ArtifactRefWithDigest {
                        artifact_ref: ArtifactRef::new(format!("replay-artifact-{case}")),
                        digest: Digest::sha256(format!("replay-artifact-bytes-{case}")),
                    }]
                } else {
                    Vec::new()
                };
                let result = retained_artifacts.first().map_or_else(
                    || json!({ "current_result": case + 1 }),
                    |artifact| json!({"kind": "artifact", "artifact": artifact}),
                );
                (
                    ModelMessage {
                        role: ModelRole::Assistant,
                        content: vec![ModelContent::ToolCall {
                            call_id: call_id.clone(),
                            name: "lookup".to_owned(),
                            arguments: json!({ "current": case }),
                            extensions: Default::default(),
                        }],
                    },
                    ModelMessage {
                        role: ModelRole::Tool,
                        content: vec![ModelContent::ToolResult {
                            call_id,
                            result,
                            is_error: false,
                        }],
                    },
                    retained_artifacts,
                )
            });
            if let Some((assistant, tool, retained_artifacts)) = &current_exchange {
                push_session_record(
                    &mut records,
                    &session_id,
                    &current_run_id,
                    case,
                    AgentSessionEvent::ToolExchangeCommitted {
                        request_id: ModelRequestId::new(format!("current-request-{case}")),
                        assistant: assistant.clone(),
                        tool: tool.clone(),
                        retained_artifacts: retained_artifacts.clone(),
                        usage: None,
                    },
                );
                current_tool_traces += 1;
            }

            let compacted = case % 3 != 0;
            let summary =
                ModelMessage::text(ModelRole::System, format!("durable-summary-for-{case}"));
            if compacted {
                let source = SessionSourceRange {
                    first_session_seq: 1,
                    last_session_seq: 3,
                };
                let source_digest = session_range_digest(&records, &source).unwrap();
                push_session_record(
                    &mut records,
                    &session_id,
                    &current_run_id,
                    case,
                    AgentSessionEvent::CompactionCommitted {
                        source,
                        source_digest,
                        policy_digest: policy_digest.clone(),
                        summary_config_digest: summary_config_digest.clone(),
                        summary: summary.clone(),
                        strategy: "session-replay-summary".to_owned(),
                        model: None,
                        version: "1".to_owned(),
                    },
                );
                compacted_traces += 1;
            }
            let uncertainty = (case % 5 == 0).then(|| {
                let effect_call_id = ToolCallId::new(format!("replay-effect-{case}"));
                let model_call_id = ModelToolCallId::new(format!("replay-model-call-{case}"));
                let tool_name = "replay-effect-tool".to_owned();
                let message = "effect acknowledgement missing".to_owned();
                push_session_record(
                    &mut records,
                    &session_id,
                    &old_run_id,
                    case,
                    AgentSessionEvent::EffectUncertaintyCommitted {
                        effect_call_id: effect_call_id.clone(),
                        model_call_id: model_call_id.clone(),
                        tool_name: tool_name.clone(),
                        message: message.clone(),
                    },
                );
                effect_uncertainty_message(&effect_call_id, &model_call_id, &tool_name, &message)
            });
            validate_session_trace(&session_id, &records).unwrap();

            let persisted_bytes = serde_json::to_vec(&records).unwrap();
            let persisted: Vec<AgentSessionRecord> =
                serde_json::from_slice(&persisted_bytes).unwrap();
            validate_session_trace(&session_id, &persisted).unwrap();
            let groups = replay_groups(&persisted, &current_run_id, &BTreeMap::new()).unwrap();
            let selected = groups.keys().copied().collect::<BTreeSet<_>>();
            let replayed = assemble_messages(&persisted, &None, &groups, &selected);

            let mut online = if compacted {
                vec![summary, old_tail, current_input]
            } else {
                vec![
                    old_input,
                    old_assistant,
                    old_tool,
                    old_output,
                    old_tail,
                    current_input,
                ]
            };
            if let Some((assistant, tool, _)) = current_exchange {
                online.push(assistant);
                online.push(tool);
            }
            if let Some(uncertainty) = uncertainty {
                online.insert(usize::from(compacted), uncertainty);
            }
            assert_eq!(replayed, online);
            let replayed_calls = replayed
                .iter()
                .flat_map(|message| message.content.iter())
                .filter(|content| matches!(content, ModelContent::ToolCall { .. }))
                .count();
            let replayed_results = replayed
                .iter()
                .flat_map(|message| message.content.iter())
                .filter(|content| matches!(content, ModelContent::ToolResult { .. }))
                .count();
            assert_eq!(replayed_calls, replayed_results);
        }

        assert_eq!(compacted_traces, 6_666);
        assert_eq!(current_tool_traces, 5_000);
    }

    #[test]
    fn ten_thousand_journal_policy_combinations_select_one_deterministic_traceable_source() {
        const HISTORIES: usize = 100;
        const POLICIES_PER_HISTORY: usize = 100;

        let mut seed = 0xC04D_AC71_0A11_CE55u64;
        let mut selected = 0usize;
        let mut deferred = 0usize;

        for history_index in 0..HISTORIES {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let record_count = 16 + (seed % 33) as usize;
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let current_sequence = 1 + (seed % record_count as u64);
            let session_id = AgentSessionId::new(format!("compaction-session-{history_index}"));
            let old_run_id = RunId::new(format!("compaction-old-{history_index}"));
            let current_run_id = RunId::new(format!("compaction-current-{history_index}"));
            let records = (1..=record_count as u64)
                .map(|session_seq| {
                    AgentSessionRecord::seal(
                        AgentSessionEventDraft {
                            event_id: AgentSessionEventId::new(format!(
                                "compaction-event-{history_index}-{session_seq}"
                            )),
                            session_id: session_id.clone(),
                            run_id: if session_seq == current_sequence {
                                current_run_id.clone()
                            } else {
                                old_run_id.clone()
                            },
                            payload: AgentSessionEvent::RunInputCommitted {
                                message: ModelMessage::text(
                                    ModelRole::User,
                                    format!("history-{history_index}-{session_seq}"),
                                ),
                            },
                        },
                        session_seq,
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>();
            validate_session_trace(&session_id, &records).unwrap();

            for _ in 0..POLICIES_PER_HISTORY {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let minimum_source_records = 1 + (seed % 12) as usize;
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let keep_recent_records = 1 + (seed % 12) as usize;
                let policy = SessionCompactionPolicy {
                    minimum_source_records,
                    keep_recent_records,
                };
                let policy_digest = policy.digest().unwrap();
                assert_eq!(policy.digest().unwrap(), policy_digest);
                assert_ne!(
                    SessionCompactionPolicy {
                        minimum_source_records,
                        keep_recent_records: keep_recent_records + 1,
                    }
                    .digest()
                    .unwrap(),
                    policy_digest
                );

                let first = select_compaction_source(&records, &current_run_id, &policy);
                let second = select_compaction_source(&records, &current_run_id, &policy);
                assert_eq!(first, second);

                let historical_sequences = (1..=record_count as u64)
                    .filter(|sequence| *sequence != current_sequence)
                    .collect::<Vec<_>>();
                let source_len = historical_sequences
                    .iter()
                    .rev()
                    .nth(keep_recent_records - 1)
                    .map_or(0, |sequence| (*sequence - 1) as usize);
                let expected = if historical_sequences.len()
                    < minimum_source_records + keep_recent_records
                {
                    None
                } else if current_sequence as usize > source_len {
                    Some(SessionSourceRange {
                        first_session_seq: 1,
                        last_session_seq: source_len as u64,
                    })
                } else if current_sequence.saturating_sub(1) >= minimum_source_records as u64 {
                    Some(SessionSourceRange {
                        first_session_seq: 1,
                        last_session_seq: current_sequence - 1,
                    })
                } else if source_len as u64 - current_sequence >= minimum_source_records as u64 {
                    Some(SessionSourceRange {
                        first_session_seq: current_sequence + 1,
                        last_session_seq: source_len as u64,
                    })
                } else {
                    None
                };
                assert_eq!(first, expected);

                if let Some(source) = first {
                    source.validate().unwrap();
                    let source_records = &records
                        [(source.first_session_seq - 1) as usize..source.last_session_seq as usize];
                    assert!(source_records.len() >= minimum_source_records);
                    assert!(source_records
                        .iter()
                        .all(|record| record.run_id != current_run_id));
                    assert!(
                        historical_sequences
                            .iter()
                            .filter(|sequence| **sequence > source.last_session_seq)
                            .count()
                            >= keep_recent_records
                    );
                    assert!(session_range_digest(&records, &source).unwrap().is_sha256());
                    selected += 1;
                } else {
                    deferred += 1;
                }
            }
        }

        assert_eq!(selected + deferred, HISTORIES * POLICIES_PER_HISTORY);
        assert!(selected > 0);
        assert!(deferred > 0);
    }

    #[test]
    fn compaction_includes_artifacts_and_advances_around_uncertain_effect_barriers() {
        let session_id = AgentSessionId::new("barrier-session");
        let old_run_id = RunId::new("barrier-old-run");
        let current_run_id = RunId::new("barrier-current-run");
        let artifact = ArtifactRefWithDigest {
            artifact_ref: ArtifactRef::new("barrier-artifact"),
            digest: Digest::sha256("barrier-artifact-bytes"),
        };
        let artifact_call = ModelToolCallId::new("barrier-artifact-call");
        let artifact_exchange = AgentSessionEvent::ToolExchangeCommitted {
            request_id: ModelRequestId::new("barrier-artifact-request"),
            assistant: ModelMessage {
                role: ModelRole::Assistant,
                content: vec![ModelContent::ToolCall {
                    call_id: artifact_call.clone(),
                    name: "artifact_source".to_owned(),
                    arguments: json!({}),
                    extensions: Default::default(),
                }],
            },
            tool: ModelMessage {
                role: ModelRole::Tool,
                content: vec![ModelContent::ToolResult {
                    call_id: artifact_call,
                    result: json!({"artifact": artifact.clone()}),
                    is_error: false,
                }],
            },
            retained_artifacts: vec![artifact],
            usage: None,
        };
        let mut records = Vec::new();
        for sequence in 1..=12_u64 {
            let payload = match sequence {
                4 => artifact_exchange.clone(),
                8 => AgentSessionEvent::EffectUncertaintyCommitted {
                    effect_call_id: ToolCallId::new("barrier-effect"),
                    model_call_id: ModelToolCallId::new("barrier-model-call"),
                    tool_name: "dangerous_tool".to_owned(),
                    message: "effect may have happened".to_owned(),
                },
                _ => AgentSessionEvent::RunInputCommitted {
                    message: ModelMessage::text(
                        ModelRole::User,
                        format!("barrier-history-{sequence}"),
                    ),
                },
            };
            push_session_record(&mut records, &session_id, &old_run_id, sequence, payload);
        }
        let policy = SessionCompactionPolicy {
            minimum_source_records: 3,
            keep_recent_records: 2,
        };
        let first = select_compaction_source(&records, &current_run_id, &policy).unwrap();
        assert_eq!(
            first,
            SessionSourceRange {
                first_session_seq: 1,
                last_session_seq: 7,
            }
        );
        let source_digest = session_range_digest(&records, &first).unwrap();
        push_session_record(
            &mut records,
            &session_id,
            &old_run_id,
            "first-compaction",
            AgentSessionEvent::CompactionCommitted {
                source: first,
                source_digest,
                policy_digest: policy.digest().unwrap(),
                summary_config_digest: Digest::sha256("barrier-summary-config"),
                summary: ModelMessage::text(ModelRole::System, "first barrier summary"),
                strategy: "barrier-test".to_owned(),
                model: None,
                version: "1".to_owned(),
            },
        );
        for sequence in 14..=18_u64 {
            push_session_record(
                &mut records,
                &session_id,
                &old_run_id,
                sequence,
                AgentSessionEvent::RunInputCommitted {
                    message: ModelMessage::text(
                        ModelRole::User,
                        format!("post-compaction-{sequence}"),
                    ),
                },
            );
        }
        let second = select_compaction_source(&records, &current_run_id, &policy).unwrap();
        assert_eq!(
            second,
            SessionSourceRange {
                first_session_seq: 9,
                last_session_seq: 12,
            }
        );
    }

    #[tokio::test]
    async fn ten_thousand_generated_long_histories_retain_every_fittable_safety_and_task_anchor() {
        const HISTORIES: usize = 100;
        const CONFIGS_PER_HISTORY: usize = 100;

        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        let meter = Arc::new(JsonSizeTokenMeter::new(1).unwrap());
        let engine = AgentSessionContextEngine::new(store.clone(), meter.clone());
        let system = ModelMessage::text(ModelRole::System, "stable system policy");
        let tools = vec![ModelToolDefinition {
            name: "inspect".to_owned(),
            description: "Inspect one generated value".to_owned(),
            input_schema: json!({
                "type": "object",
                "required": ["value"],
                "properties": { "value": { "type": "string" } },
                "additionalProperties": false
            }),
        }];
        let mut seed = 0xA6E7_5E55_D15C_A11Du64;
        let mut successful = 0usize;
        let mut overflowed = 0usize;

        for history_index in 0..HISTORIES {
            let session_id = AgentSessionId::new(format!("budget-session-{history_index}"));
            let old_run_id = RunId::new(format!("budget-old-{history_index}"));
            let current_run_id = RunId::new(format!("budget-current-{history_index}"));
            for sequence in 1..=12u64 {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let width = 12 + (seed % 96) as usize;
                let payload = if sequence % 3 == 0 {
                    let call_id =
                        ModelToolCallId::new(format!("budget-call-{history_index}-{sequence}"));
                    AgentSessionEvent::ToolExchangeCommitted {
                        request_id: ModelRequestId::new(format!(
                            "budget-request-{history_index}-{sequence}"
                        )),
                        assistant: ModelMessage {
                            role: ModelRole::Assistant,
                            content: vec![ModelContent::ToolCall {
                                call_id: call_id.clone(),
                                name: "inspect".to_owned(),
                                arguments: json!({ "value": "x".repeat(width) }),
                                extensions: Default::default(),
                            }],
                        },
                        tool: ModelMessage {
                            role: ModelRole::Tool,
                            content: vec![ModelContent::ToolResult {
                                call_id,
                                result: json!({ "observed": "y".repeat(width / 2 + 1) }),
                                is_error: false,
                            }],
                        },
                        retained_artifacts: Vec::new(),
                        usage: None,
                    }
                } else {
                    AgentSessionEvent::RunInputCommitted {
                        message: ModelMessage::text(
                            ModelRole::User,
                            format!("history-{history_index}-{sequence}-{}", "z".repeat(width)),
                        ),
                    }
                };
                append_session_payload(
                    &store,
                    &session_id,
                    &old_run_id,
                    format!("budget-event-{history_index}-{sequence}"),
                    payload,
                )
                .await;
            }
            let artifact = ArtifactRefWithDigest {
                artifact_ref: ArtifactRef::new(format!("artifact-{history_index}")),
                digest: Digest::sha256(format!("artifact-bytes-{history_index}")),
            };
            let artifact_call_id = ModelToolCallId::new(format!("artifact-call-{history_index}"));
            append_session_payload(
                &store,
                &session_id,
                &old_run_id,
                format!("budget-artifact-{history_index}"),
                AgentSessionEvent::ToolExchangeCommitted {
                    request_id: ModelRequestId::new(format!("artifact-request-{history_index}")),
                    assistant: ModelMessage {
                        role: ModelRole::Assistant,
                        content: vec![ModelContent::ToolCall {
                            call_id: artifact_call_id.clone(),
                            name: "artifact_source".to_owned(),
                            arguments: json!({}),
                            extensions: Default::default(),
                        }],
                    },
                    tool: ModelMessage {
                        role: ModelRole::Tool,
                        content: vec![ModelContent::ToolResult {
                            call_id: artifact_call_id,
                            result: json!({
                                "kind": "artifact",
                                "artifact": artifact.clone(),
                                "summary": "bounded generated Artifact"
                            }),
                            is_error: false,
                        }],
                    },
                    retained_artifacts: vec![artifact.clone()],
                    usage: None,
                },
            )
            .await;
            let uncertain_effect_call = format!("uncertain-effect-{history_index}");
            let uncertain_model_call = format!("uncertain-model-call-{history_index}");
            append_session_payload(
                &store,
                &session_id,
                &old_run_id,
                format!("budget-uncertain-effect-{history_index}"),
                AgentSessionEvent::EffectUncertaintyCommitted {
                    effect_call_id: ToolCallId::new(&uncertain_effect_call),
                    model_call_id: ModelToolCallId::new(&uncertain_model_call),
                    tool_name: "generated_effect".to_owned(),
                    message: "dispatch acknowledgement was lost".to_owned(),
                },
            )
            .await;
            append_session_payload(
                &store,
                &session_id,
                &current_run_id,
                format!("budget-current-event-{history_index}"),
                AgentSessionEvent::RunInputCommitted {
                    message: ModelMessage::text(
                        ModelRole::User,
                        format!("current-task-{history_index}"),
                    ),
                },
            )
            .await;
            for (kind, tool_name) in [
                ("pending-input", "orchestral_request_input"),
                ("pending-approval", "approval_guarded_tool"),
            ] {
                let call_id = ModelToolCallId::new(format!("{kind}-call-{history_index}"));
                append_session_payload(
                    &store,
                    &session_id,
                    &current_run_id,
                    format!("budget-{kind}-{history_index}"),
                    AgentSessionEvent::ToolExchangeCommitted {
                        request_id: ModelRequestId::new(format!("{kind}-request-{history_index}")),
                        assistant: ModelMessage {
                            role: ModelRole::Assistant,
                            content: vec![ModelContent::ToolCall {
                                call_id: call_id.clone(),
                                name: tool_name.to_owned(),
                                arguments: json!({"marker": kind}),
                                extensions: Default::default(),
                            }],
                        },
                        tool: ModelMessage {
                            role: ModelRole::Tool,
                            content: vec![ModelContent::ToolResult {
                                call_id,
                                result: json!({"status": "resolved", "marker": kind}),
                                is_error: false,
                            }],
                        },
                        retained_artifacts: Vec::new(),
                        usage: None,
                    },
                )
                .await;
            }

            let records = store.load_session(&session_id).await.unwrap();
            let groups = replay_groups(&records, &current_run_id, &BTreeMap::new()).unwrap();
            let pinned = groups
                .values()
                .filter(|group| group.pinned)
                .map(|group| group.key)
                .collect::<BTreeSet<_>>();
            let pinned_tokens = meter
                .count_request_input(
                    &assemble_messages(&records, &Some(system.clone()), &groups, &pinned),
                    &tools,
                )
                .unwrap();
            let mut old_keys = groups
                .values()
                .rev()
                .filter(|group| !group.pinned)
                .map(|group| group.key)
                .collect::<Vec<_>>();
            // The history window starts with the last user instruction and
            // then takes the newest remaining complete exchanges. Determine
            // the expected instruction independently from the raw journal.
            let latest_input = records
                .iter()
                .rev()
                .find(|r| {
                    r.run_id == old_run_id
                        && matches!(r.payload, AgentSessionEvent::RunInputCommitted { .. })
                })
                .unwrap();
            old_keys.sort_by_key(|seq| *seq != latest_input.session_seq);
            let mut recent = pinned.clone();
            let mut recent_prefixes = Vec::new();
            for key in &old_keys {
                recent.insert(*key);
                recent_prefixes.push((
                    recent.clone(),
                    meter
                        .count_request_input(
                            &assemble_messages(&records, &Some(system.clone()), &groups, &recent),
                            &tools,
                        )
                        .unwrap(),
                ));
            }

            for config_index in 0..CONFIGS_PER_HISTORY {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let max_context_tokens = 320 + seed % 4_681;
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let reserved_output_tokens = 1 + seed % (max_context_tokens - 1);
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let history_limit = 1 + (seed % 12) as usize;
                let input_budget = max_context_tokens - reserved_output_tokens;
                let config_digest =
                    Digest::sha256(format!("budget-config-{history_index}-{config_index}"));
                let projected = engine
                    .project(SessionContextRequest {
                        session_id: session_id.clone(),
                        current_run_id: current_run_id.clone(),
                        through_session_seq: None,
                        system_message: Some(system.clone()),
                        tools: tools.clone(),
                        history_limit,
                        max_context_tokens,
                        reserved_output_tokens,
                        config_digest: config_digest.clone(),
                        allowed_skill_digests: BTreeMap::new(),
                    })
                    .await;

                if input_budget < pinned_tokens {
                    assert!(matches!(
                        projected,
                        Err(SessionContextError::ContextOverflow { used, budget })
                            if used == pinned_tokens && budget == input_budget
                    ));
                    overflowed += 1;
                    continue;
                }

                let projection = projected.expect("fittable pinned context projects");
                let actual = meter
                    .count_request_input(&projection.messages, &tools)
                    .unwrap();
                assert_eq!(actual, projection.used_input_tokens);
                assert!(actual <= input_budget);
                assert_eq!(projection.input_budget_tokens, input_budget);
                assert_eq!(projection.config_digest, config_digest);
                assert_eq!(projection.through_session_seq, records.len() as u64);
                let selected = projection
                    .included_ranges
                    .iter()
                    .map(|range| {
                        assert_eq!(range.first_session_seq, range.last_session_seq);
                        range.first_session_seq
                    })
                    .collect::<BTreeSet<_>>();
                assert!(pinned.is_subset(&selected));
                assert!(selected.len() <= pinned.len() + history_limit);
                let rendered = serde_json::to_string(&projection.messages).unwrap();
                assert!(rendered.contains("stable system policy"));
                assert!(rendered.contains(&format!("current-task-{history_index}")));
                let artifact_selected = selected.iter().any(|seq| {
                    matches!(
                        &records[(*seq - 1) as usize].payload,
                        AgentSessionEvent::ToolExchangeCommitted { retained_artifacts, .. }
                            if retained_artifacts.contains(&artifact)
                    )
                });
                assert_eq!(
                    rendered.contains(artifact.artifact_ref.as_str()),
                    artifact_selected
                );
                assert!(rendered.contains(&uncertain_effect_call));
                assert!(rendered.contains(&uncertain_model_call));
                assert!(rendered.contains(&format!("pending-input-call-{history_index}")));
                assert!(rendered.contains(&format!("pending-approval-call-{history_index}")));
                let eligible_history = old_keys
                    .iter()
                    .take(history_limit)
                    .copied()
                    .collect::<BTreeSet<_>>();
                assert!(selected
                    .difference(&pinned)
                    .all(|key| eligible_history.contains(key)));
                if let Some((required, _)) =
                    recent_prefixes.iter().rev().find(|(required, tokens)| {
                        required.len().saturating_sub(pinned.len()) <= history_limit
                            && *tokens <= input_budget
                    })
                {
                    assert!(required.is_subset(&selected));
                }
                let calls = projection
                    .messages
                    .iter()
                    .flat_map(|message| message.content.iter())
                    .filter_map(|content| match content {
                        ModelContent::ToolCall { call_id, .. } => Some(call_id.clone()),
                        _ => None,
                    })
                    .collect::<BTreeSet<_>>();
                let results = projection
                    .messages
                    .iter()
                    .flat_map(|message| message.content.iter())
                    .filter_map(|content| match content {
                        ModelContent::ToolResult { call_id, .. } => Some(call_id.clone()),
                        _ => None,
                    })
                    .collect::<BTreeSet<_>>();
                assert_eq!(calls, results);
                successful += 1;
            }
        }

        assert_eq!(successful + overflowed, HISTORIES * CONFIGS_PER_HISTORY);
        assert!(successful > 0);
        assert!(overflowed > 0);
    }

    #[test]
    fn replay_groups_retains_latest_current_run_inline_data_across_tool_exchanges() {
        let session_id = AgentSessionId::new("inline-data-session");
        let old_run_id = RunId::new("old-run");
        let current_run_id = RunId::new("current-run");
        let old_image = ModelMessage {
            role: ModelRole::User,
            content: vec![
                ModelContent::Text {
                    text: "old screenshot".to_owned(),
                },
                ModelContent::Data {
                    media_type: "image/png".to_owned(),
                    value: json!("iVBORw0KGgoAAAANSUhEUg=="),
                },
            ],
        };
        let current_image = ModelMessage {
            role: ModelRole::User,
            content: vec![
                ModelContent::Text {
                    text: "current screenshot".to_owned(),
                },
                ModelContent::Data {
                    media_type: "image/png".to_owned(),
                    value: json!("iVBORw0KGgoAAAANSUhEUg=="),
                },
            ],
        };
        let mut records = Vec::new();
        push_session_record(
            &mut records,
            &session_id,
            &old_run_id,
            1,
            AgentSessionEvent::RunInputCommitted { message: old_image },
        );
        push_session_record(
            &mut records,
            &session_id,
            &current_run_id,
            2,
            AgentSessionEvent::RunInputCommitted {
                message: current_image.clone(),
            },
        );
        for round in 1..=4_u64 {
            let call_id = ModelToolCallId::new(format!("call-{round}"));
            push_session_record(
                &mut records,
                &session_id,
                &current_run_id,
                2 + round,
                AgentSessionEvent::ToolExchangeCommitted {
                    request_id: ModelRequestId::new(format!("req-{round}")),
                    assistant: ModelMessage {
                        role: ModelRole::Assistant,
                        content: vec![ModelContent::ToolCall {
                            call_id: call_id.clone(),
                            name: "inspect".to_owned(),
                            arguments: json!({"round": round}),
                            extensions: Default::default(),
                        }],
                    },
                    tool: ModelMessage {
                        role: ModelRole::Tool,
                        content: vec![ModelContent::ToolResult {
                            call_id,
                            result: json!({"ok": true}),
                            is_error: false,
                        }],
                    },
                    retained_artifacts: Vec::new(),
                    usage: None,
                },
            );
        }
        let groups = replay_groups(&records, &current_run_id, &BTreeMap::new()).unwrap();
        assert!(matches!(
            &groups[&1].messages[0].content[1],
            ModelContent::Text { text } if text.contains("historical inline data")
        ));
        assert_eq!(groups[&2].messages[0], current_image);
    }
}

#[cfg(test)]
mod historical_retention_tests;
