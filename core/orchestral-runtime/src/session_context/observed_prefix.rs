//! Immutable, Run-scoped evidence for soft planning after a completed request.

use super::*;
use orchestral_core::model_protocol::ModelRequestId;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextInputSignature {
    /// Stable messages only. Host notices expire after the current request.
    pub messages_len: usize,
    pub messages_digest: Digest,
    pub tools_digest: Digest,
    /// Always the unadjusted estimate, including full request/tool overhead.
    pub raw_estimate_tokens: u64,
    /// Raw cost of the stable input, present only when a notice was appended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before_notice_tokens: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservedPrefixAnchor {
    pub run_id: RunId,
    pub config_digest: Digest,
    pub source_request_id: ModelRequestId,
    pub input: ContextInputSignature,
    pub observed_input_tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextPlanningTrace {
    pub input: ContextInputSignature,
    /// The prior observation supplied to this projection, not its successor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<ObservedPrefixAnchor>,
}

fn digest<T: Serialize + ?Sized>(value: &T) -> Result<Digest, ModelError> {
    serde_jcs::to_vec(value)
        .map(Digest::sha256)
        .map_err(|error| ModelError::invalid_request(error.to_string()))
}

impl ContextInputSignature {
    pub(crate) fn validate(&self) -> bool {
        self.messages_len > 0
            && self.messages_digest.is_sha256()
            && self.tools_digest.is_sha256()
            && self
                .before_notice_tokens
                .is_none_or(|base| base <= self.raw_estimate_tokens)
    }
}

impl ObservedPrefixAnchor {
    pub(crate) fn validate(&self) -> bool {
        !self.run_id.is_empty()
            && self.config_digest.is_sha256()
            && !self.source_request_id.is_empty()
            && self.input.validate()
            && self.observed_input_tokens > 0
    }

    fn matches(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
        committed_steers: &[ModelMessage],
    ) -> Result<bool, ModelError> {
        let Some((prefix, suffix)) = messages.split_at_checked(self.input.messages_len) else {
            return Ok(false);
        };
        // A User role alone does not prove an append. Match every text steer
        // in order against the inputs actually committed since the observation.
        let mut steers = committed_steers.iter();
        for message in suffix {
            if matches!(message.role, ModelRole::Assistant | ModelRole::Tool)
                || placement::is_summary_context(message)
            {
                continue;
            }
            if message.role != ModelRole::User
                || message.content.is_empty()
                || !message
                    .content
                    .iter()
                    .all(|part| matches!(part, ModelContent::Text { .. }))
                || steers.next() != Some(message)
            {
                return Ok(false);
            }
        }
        Ok(steers.next().is_none()
            && digest(prefix)? == self.input.messages_digest
            && digest(tools)? == self.input.tools_digest)
    }

    fn estimate(
        &self,
        meter: &dyn ModelTokenMeter,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
        committed_steers: &[ModelMessage],
    ) -> Result<ModelContextEstimate, ModelError> {
        let raw = meter.estimate_context_input(messages, tools)?;
        if raw.accounting != ModelTokenAccounting::Estimated
            || !self.matches(messages, tools, committed_steers)?
        {
            return Ok(raw);
        }
        // A short new exchange can cost less than the expired notices. Allow
        // only this measured decrease, never a shrinking stable prefix.
        let previous = self.input.raw_estimate_tokens;
        let tokens = if raw.tokens >= previous {
            self.observed_input_tokens
                .checked_add(raw.tokens - previous)
        } else if self
            .input
            .before_notice_tokens
            .is_some_and(|base| raw.tokens >= base)
        {
            self.observed_input_tokens
                .checked_sub(previous - raw.tokens)
        } else {
            None
        };
        let Some(tokens) = tokens.filter(|tokens| *tokens > 0) else {
            return Ok(raw);
        };
        if tokens > meter.count_request_input(messages, tools)? {
            return Ok(raw);
        }
        Ok(ModelContextEstimate {
            tokens,
            accounting: ModelTokenAccounting::Estimated,
        })
    }
}

// A single projection/compaction operation owns this immutable view. The
// provider's original meter and every hard accounting call remain unchanged.
struct ObservedPrefixMeter {
    inner: Arc<dyn ModelTokenMeter>,
    anchor: ObservedPrefixAnchor,
    committed_steers: Vec<ModelMessage>,
}

impl ModelTokenMeter for ObservedPrefixMeter {
    fn historical_transport_overhead(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
        outputs: &[(&ModelMessage, u64)],
    ) -> u64 {
        // An observed prefix already accounts for the historical payload.
        if self.anchor.matches(messages, tools, &self.committed_steers) == Ok(false) {
            self.inner
                .historical_transport_overhead(messages, tools, outputs)
        } else {
            0
        }
    }

    fn supports_observed_prefix_estimation(&self) -> bool {
        self.inner.supports_observed_prefix_estimation()
    }

    fn meter_descriptor(&self) -> ModelTokenMeterDescriptor {
        self.inner.meter_descriptor()
    }

    fn count_request_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<u64, ModelError> {
        self.inner.count_request_input(messages, tools)
    }

    fn estimate_context_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<ModelContextEstimate, ModelError> {
        self.anchor
            .estimate(self.inner.as_ref(), messages, tools, &self.committed_steers)
    }
}

impl AgentSessionContextEngine {
    pub(crate) fn with_observed_prefix(
        &self,
        run_id: &RunId,
        config_digest: &Digest,
        anchor: Option<&ObservedPrefixAnchor>,
        committed_steers: &[ModelMessage],
    ) -> Self {
        let anchor = anchor.filter(|anchor| {
            self.token_meter.supports_observed_prefix_estimation()
                && anchor.validate()
                && &anchor.run_id == run_id
                && &anchor.config_digest == config_digest
        });
        let token_meter = match anchor {
            Some(anchor) => Arc::new(ObservedPrefixMeter {
                inner: self.token_meter.clone(),
                anchor: anchor.clone(),
                committed_steers: committed_steers.to_vec(),
            }) as Arc<dyn ModelTokenMeter>,
            None => self.token_meter.clone(),
        };
        Self {
            journal: self.journal.clone(),
            token_meter,
            project_references: self.project_references.clone(),
            trailing_system: self.trailing_system.clone(),
            test_notices: self.test_notices.clone(),
        }
    }

    pub(crate) fn planning_trace(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
        anchor: Option<&ObservedPrefixAnchor>,
    ) -> Result<Option<ContextPlanningTrace>, SessionContextError> {
        if !self.token_meter.supports_observed_prefix_estimation() {
            return Ok(None);
        }
        let trace = || -> Result<_, ModelError> {
            let raw = self.token_meter.estimate_context_input(messages, tools)?;
            if raw.accounting != ModelTokenAccounting::Estimated {
                return Ok(None);
            }
            Ok(Some(ContextPlanningTrace {
                input: ContextInputSignature {
                    messages_len: messages.len(),
                    messages_digest: digest(messages)?,
                    tools_digest: digest(tools)?,
                    raw_estimate_tokens: raw.tokens,
                    before_notice_tokens: None,
                },
                anchor: anchor.cloned(),
            }))
        };
        trace().map_err(|error| SessionContextError::InvalidRequest(error.to_string()))
    }
}

/// Selection from the same Run's last completed request. The existing
/// checkpoint supplies the ranges. They are hints, never proof of a match.
#[derive(Debug)]
pub(crate) struct PreviousInput {
    pub anchor: ObservedPrefixAnchor,
    pub included: Vec<SessionSourceRange>,
    /// Only dual-committed inputs since this observation, never queued edits.
    pub committed_steers: Vec<ModelMessage>,
    pub budget: u64,
    pub history_limit: usize,
}

impl PreviousInput {
    pub(super) fn candidate(
        &self,
        engine: &AgentSessionContextEngine,
        request: &SessionContextRequest,
        records: &[AgentSessionRecord],
        groups: &BTreeMap<u64, MessageGroup>,
        retained_anchor: Option<u64>,
    ) -> Option<(BTreeSet<u64>, MeasuredCandidate)> {
        let budget = request.max_context_tokens - request.reserved_output_tokens;
        if self.budget > budget
            || self.history_limit != request.history_limit
            || self.anchor.run_id != request.current_run_id
            || self.anchor.config_digest != request.config_digest
            || !self.anchor.validate()
            || !engine.token_meter.supports_observed_prefix_estimation()
        {
            return None;
        }
        let mut selected = BTreeSet::new();
        let mut history = 0;
        let mut anchor_only_summary = None;
        for group in groups.values() {
            if !group.pinned {
                let mut ranges = group.projected_ranges(retained_anchor).peekable();
                if ranges.peek().is_none() {
                    // A summary of just the restored record has no independent
                    // range. Only the request digest can tell if it was sent.
                    anchor_only_summary = Some(group.key);
                    continue;
                }
                if !ranges.all(|source| self.included.contains(&source)) {
                    continue;
                }
                history += 1;
            }
            selected.insert(group.key);
        }
        if history == 0 || history > request.history_limit {
            return None;
        }
        let reconstruct = |selection: &BTreeSet<u64>| {
            let messages = engine.assemble(records, request, groups, selection);
            self.anchor
                .matches(&messages, &request.tools, &self.committed_steers)
                .ok()?
                .then_some(messages)
        };
        let messages = reconstruct(&selected).or_else(|| {
            selected.insert(anchor_only_summary.filter(|_| history < request.history_limit)?);
            reconstruct(&selected)
        })?;
        let cost = engine
            .selection_cost(&messages, &request.tools, ContextTokenPolicy::Planning)
            .ok()?;
        (cost.tokens() <= budget).then_some((selected, MeasuredCandidate { messages, cost }))
    }
}

/// A prior observation only changes the historical share, never dispatch
/// accounting. Replay uses the recorded selection and rechecks the complete
/// request digest instead of depending on another Run's continued availability.
pub(crate) enum HistorySource<'a> {
    Ordinary,
    RecordedFull,
    Previous {
        lookup: &'a (dyn Fn(&AgentSessionRecord) -> Option<ObservedPrefixAnchor> + Sync),
        cached: &'a (dyn Fn(&AgentSessionRecord) -> bool + Sync),
    },
}

fn previous_output<'a>(
    request: &SessionContextRequest,
    records: &'a [AgentSessionRecord],
) -> Option<&'a AgentSessionRecord> {
    let first = records
        .iter()
        .position(|r| r.run_id == request.current_run_id)?;
    let previous = records.get(first.checked_sub(1)?)?;
    if records[first..]
        .iter()
        .any(|r| r.run_id != request.current_run_id)
    {
        return None;
    }
    Some(previous)
}

impl HistorySource<'_> {
    // Never open a previous checkpoint just to optimize selection. For cold
    // history, keep the original lookup after ordinary selection falls short.
    pub(super) fn ready(
        &self,
        request: &SessionContextRequest,
        records: &[AgentSessionRecord],
    ) -> bool {
        match self {
            Self::Ordinary => false,
            Self::RecordedFull => request.through_session_seq.is_some(),
            Self::Previous { cached, .. } => previous_output(request, records).is_some_and(cached),
        }
    }

    pub(super) fn accepts(
        &self,
        request: &SessionContextRequest,
        records: &[AgentSessionRecord],
        allowance: u64,
        assemble: impl FnOnce() -> Vec<ModelMessage>,
    ) -> Option<Vec<ModelMessage>> {
        let lookup = match self {
            Self::Ordinary => return None,
            Self::RecordedFull => return request.through_session_seq.is_some().then(assemble),
            Self::Previous { lookup, .. } => lookup,
        };
        let previous = previous_output(request, records)?;
        let AgentSessionEvent::RunOutputCommitted {
            request_id,
            message,
            usage: Some(usage),
        } = &previous.payload
        else {
            return None;
        };
        let input = usage.input_tokens?;
        let output = usage.output_tokens?;
        // Include even the previous system prompt and tools in the allowance.
        if input == 0 || output == 0 || input.checked_add(output)? > allowance {
            return None;
        }
        let anchor = lookup(previous)?;
        if !anchor.validate()
            || anchor.run_id != previous.run_id
            || anchor.config_digest != request.config_digest
            || anchor.observed_input_tokens != input
            || anchor.source_request_id != *request_id
            || digest(&request.tools).ok()? != anchor.input.tools_digest
        {
            return None;
        }
        let messages = assemble();
        let index = anchor.input.messages_len;
        if messages.get(index)? != message
            || digest(&messages[..index]).ok()? != anchor.input.messages_digest
        {
            return None;
        }
        Some(messages)
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod follow_up;
