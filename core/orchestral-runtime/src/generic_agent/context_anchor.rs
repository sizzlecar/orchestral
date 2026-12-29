use super::test_reports::TestHistory;
use super::*;
use crate::session_context::observed_prefix::{ObservedPrefixAnchor, PreviousInput};

impl PreviousInput {
    pub(super) fn from_trace(
        anchor: ObservedPrefixAnchor,
        trace: &GenericModelContextTrace,
    ) -> Self {
        Self {
            anchor,
            included: trace.included_ranges.clone(),
            committed_steers: Vec::new(),
            budget: trace.input_budget_tokens,
            history_limit: trace.history_limit,
        }
    }

    // Recovery must see the same steer evidence as the live loop. Bound the
    // scan by the observed request and the attempt being reconstructed.
    fn from_checkpoint(
        anchor: ObservedPrefixAnchor,
        trace: &GenericModelContextTrace,
        records: &[crate::generic_agent_checkpoint::GenericCheckpointRecord],
    ) -> Option<Self> {
        let observed = records.iter().rposition(|record| {
            matches!(
                &record.payload,
                GenericCheckpointEvent::ModelAttemptObserved { request_id, .. }
                    if *request_id == anchor.source_request_id
            )
        })?;
        let mut prior = Self::from_trace(anchor, trace);
        for record in &records[observed + 1..] {
            if let GenericCheckpointEvent::ProviderEventsCommitted { events } = &record.payload {
                for event in events {
                    if let AgentEvent::InputCommitted { content } = &event.payload {
                        event.causation_id.as_ref()?;
                        if event.run_id != prior.anchor.run_id {
                            return None;
                        }
                        prior
                            .committed_steers
                            .push(agent_content_message(content).ok()?);
                    }
                }
            }
        }
        Some(prior)
    }
}

pub(super) fn context_checkpoint(
    inner: &GenericInner,
    request: &AgentStartRequest,
) -> Result<Option<StoredGenericAgentRun>, SessionContextError> {
    let stored = inner
        .checkpoint_store
        .load_run(&request.run.spec.run_id)
        .map_err(|error| SessionContextError::InvalidRequest(error.to_string()))?;
    if stored.as_ref().is_some_and(|stored| {
        stored.registration.request != *request
            || stored.registration.config_digest != inner.config_digest
    }) {
        return Err(SessionContextError::InvalidRequest(
            "context checkpoint changed Run/config scope".to_owned(),
        ));
    }
    Ok(stored)
}

pub(super) fn observed_prefix_for_run(
    inner: &GenericInner,
    request: &AgentStartRequest,
) -> Result<Option<PreviousInput>, SessionContextError> {
    let Some(stored) = context_checkpoint(inner, request)? else {
        return Ok(None);
    };
    let projection = stored
        .validate()
        .map_err(|error| SessionContextError::InvalidRequest(error.to_string()))?;
    Ok(projection.observed_prefix.and_then(|anchor| {
        stored
            .records
            .iter()
            .rev()
            .find_map(|record| match &record.payload {
                GenericCheckpointEvent::ModelAttemptStarted {
                    request_id,
                    context,
                    ..
                } if *request_id == anchor.source_request_id => Some(context),
                _ => None,
            })
            .and_then(|trace| PreviousInput::from_checkpoint(anchor, trace, &stored.records))
    }))
}

/// Use the Tool count at the replayed boundary. Later actions and prior
/// sessions must not change which instructions and tools were offered.
pub(super) fn pending_output_recovery(
    stored: &StoredGenericAgentRun,
    round: u64,
    tool_call_count: u64,
) -> Option<OutputRecovery> {
    stored
        .records
        .iter()
        .rev()
        .find_map(|record| match &record.payload {
            GenericCheckpointEvent::ModelAttemptObserved {
                round: prior,
                observation,
                ..
            } if *prior < round => Some(observation),
            _ => None,
        })
        .filter(|o| o.finish_reason == ModelFinishReason::Length && o.tool_calls.is_empty())
        .map(|o| OutputRecovery::after(&o.response, tool_call_count))
}

/// Reproduce one Started boundary directly, without recursively projecting
/// prior requests or publishing a new summary. Its anchor is the old input to
/// planning; the observation of this request is only for its successor.
pub(super) async fn replay_started_context(
    inner: &GenericInner,
    request: &AgentStartRequest,
    tools: &[ModelToolDefinition],
    skills: Option<&SkillRuntime>,
    round: u64,
) -> Result<ModelRequest, SessionContextError> {
    let stored = context_checkpoint(inner, request)?.ok_or_else(|| {
        SessionContextError::InvalidRequest("missing context checkpoint".to_owned())
    })?;
    let checkpoint = stored
        .validate()
        .map_err(|error| SessionContextError::InvalidRequest(error.to_string()))?;
    let (started, request_id, request_digest, max_output_tokens, trace) = stored
        .records
        .iter()
        .enumerate()
        .find_map(|(index, record)| match &record.payload {
            GenericCheckpointEvent::ModelAttemptStarted {
                round: recorded,
                request_id,
                request_digest,
                max_output_tokens,
                context,
            } if *recorded == round => Some((
                index,
                request_id,
                request_digest,
                *max_output_tokens,
                context,
            )),
            _ => None,
        })
        .ok_or_else(|| {
            SessionContextError::InvalidRequest("missing Started context trace".to_owned())
        })?;
    // Observed is write-ahead of usage validation. A crash in that gap must
    // not execute a Tool that live execution would reject for its reservation.
    match &checkpoint.phase {
        GenericCheckpointPhase::ModelAttemptObserved {
            round: observed_round,
            boundary,
            observation,
            ..
        }
        | GenericCheckpointPhase::WorkflowAttemptOpen {
            round: observed_round,
            boundary,
            observation,
            ..
        } if *observed_round == round => {
            validate_observed_usage(
                &inner.config,
                request,
                &boundary.usage,
                observation.usage.as_ref(),
                ModelDispatchBudget {
                    projected_input_tokens: trace.used_input_tokens,
                    max_output_tokens,
                },
            )
            .map_err(|error| SessionContextError::InvalidRequest(error.message))?;
        }
        _ => {}
    }
    // Context retries advance the model round without another committed
    // boundary. They inherit the last Tool count before this attempt.
    let tool_call_count = stored
        .records
        .iter()
        .rev()
        .find_map(|record| match &record.payload {
            GenericCheckpointEvent::LoopBoundaryCommitted {
                next_model_round,
                tool_call_count,
                ..
            } if *next_model_round <= round => Some(*tool_call_count),
            _ => None,
        })
        .ok_or_else(|| {
            SessionContextError::InvalidRequest("missing Tool budget boundary".to_owned())
        })?;
    // A denial while handling this very attempt must not change its digest.
    let restricted = stored.records[..started].iter().any(|record| {
        matches!(&record.payload, GenericCheckpointEvent::ProviderEventsCommitted { events } if approval_denied(events))
    });
    let available = available_tools(inner, tools, restricted);
    let recovery = pending_output_recovery(&stored, round, tool_call_count);
    let tools = RoundTools::new(inner, request, &available, round, tool_call_count, recovery);
    let test_history = TestHistory::from(trace);
    // Replay can use the recorded selection directly. The full trace and
    // request digest below must still match, including the prior anchor.
    let previous = trace
        .planning
        .as_ref()
        .and_then(|p| p.anchor.clone())
        .and_then(|anchor| {
            PreviousInput::from_checkpoint(anchor, trace, &stored.records[..started])
        });
    let projection = project_model_context(
        inner,
        request,
        &tools.definitions,
        skills,
        None,
        Some(trace.through_session_seq),
        ModelContextBudget {
            empty_test_reports: Some(&trace.empty_test_reports),
            ambiguous_test_reports: Some(&trace.ambiguous_test_reports),
            recheck_notice: test_history.planning_notice(
                !trace.stale_test_reports.is_empty(),
                tools.can_plan_repair() && !trace.failed_test_reports.is_empty(),
            ),
            final_instruction: tools.final_instruction.as_deref(),
            step_notice: tools.step_notice(&test_history).as_deref(),
            remaining_input_tokens: Some(trace.input_budget_tokens),
            input_capacity_tokens: None,
            input_compaction_target_tokens: None,
            // An elastic turn may have kept a larger input budget than the
            // configured preferred reserve permits. Reproduce that recorded
            // budget rather than making a new planning/compaction decision.
            reserved_output_tokens: Some(
                backend_context_limit(inner)
                    .saturating_sub(trace.input_budget_tokens)
                    .min(inner.config.reserved_output_tokens),
            ),
            replay_all_history: Some(trace.deferred_ranges.is_empty()),
            observed_prefix: previous.as_ref(),
        },
    )
    .await?;
    let rebuilt = tools.request(request, round, &projection.messages, max_output_tokens);
    if model_context_trace(
        &projection,
        inner.config.history_limit,
        LocalTestReports {
            empty: Some(&trace.empty_test_reports),
            stale: Some(&trace.stale_test_reports),
            failed: trace.failed_test_reports.clone(),
            ambiguous: trace.ambiguous_test_reports.clone(),
        },
        test_history,
    ) != *trace
        || rebuilt.request_id != *request_id
        || model_request_digest(&rebuilt)
            .map_err(|error| SessionContextError::InvalidRequest(error.message))?
            != *request_digest
    {
        return Err(SessionContextError::InvalidRequest(
            "recovered Started context or request digest differs from its durable trace".to_owned(),
        ));
    }
    Ok(rebuilt)
}

/// Only an exact, terminal checkpoint can justify retaining more history.
/// Missing checkpoints (including session-only imports) use normal selection.
/// Cache a single verified binding, never a second copy of the conversation.
pub(super) fn prior_input(
    inner: &GenericInner,
    record: &orchestral_core::agent_session::AgentSessionRecord,
) -> Option<ObservedPrefixAnchor> {
    let state = || {
        inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    };
    if let Some((key, anchor)) = &state().previous_input {
        if key == &record.event_digest {
            return Some(anchor.clone());
        }
    }
    if !matches!(record.payload, AgentSessionEvent::RunOutputCommitted { .. }) {
        return None;
    }
    let anchor = verified_turn(inner, record, None)?.anchor?;
    state().previous_input = Some((record.event_digest.clone(), anchor.clone()));
    Some(anchor)
}

struct PriorTurn {
    anchor: Option<ObservedPrefixAnchor>,
    tests: TestHistory,
}

/// Only carry test identities from the exact preceding turn. A compacted
/// transcript, a model assertion or a reused call ID is not a test receipt.
pub(super) fn inherited_tests(
    inner: &GenericInner,
    request: &AgentStartRequest,
    records: &[AgentSessionRecord],
    resuming: bool,
) -> TestHistory {
    if resuming {
        // Replay this Run's own exchanges on top of its original starting
        // evidence, even when older checkpoints have since been removed.
        if let Ok(Some(stored)) = context_checkpoint(inner, request) {
            if let Some(commands) = stored.records.iter().find_map(|r| match &r.payload {
                GenericCheckpointEvent::ModelAttemptStarted { context, .. } => {
                    Some(TestHistory::from(context))
                }
                _ => None,
            }) {
                return commands;
            }
        }
    }
    let Some(start) = records.iter().position(|r| {
        r.run_id == request.run.spec.run_id
            && matches!(r.payload, AgentSessionEvent::RunInputCommitted { .. })
    }) else {
        return TestHistory::default();
    };
    let earlier = &records[..start];
    let Some(last) = earlier.last() else {
        return TestHistory::default();
    };
    if !earlier
        .iter()
        .any(|r| matches!(r.payload, AgentSessionEvent::ToolExchangeCommitted { .. }))
    {
        return TestHistory::default();
    }
    let Some(turn) = verified_turn(inner, last, Some(request)) else {
        return TestHistory::default();
    };
    if matches!(last.payload, AgentSessionEvent::RunOutputCommitted { .. }) {
        if let Some(anchor) = turn.anchor {
            inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .previous_input = Some((last.event_digest.clone(), anchor));
        }
    }
    turn.tests
}

fn verified_turn(
    inner: &GenericInner,
    record: &AgentSessionRecord,
    successor: Option<&AgentStartRequest>,
) -> Option<PriorTurn> {
    let (request_id, message, usage) = match &record.payload {
        AgentSessionEvent::RunOutputCommitted {
            request_id,
            message,
            usage,
        }
        | AgentSessionEvent::RunOutputUnverified {
            request_id,
            message,
            usage,
            ..
        } => (request_id, message, usage),
        _ => return None,
    };
    let stored = inner.checkpoint_store.load_run(&record.run_id).ok()??;
    let spec = &stored.registration.request.run.spec;
    if stored.registration.config_digest != inner.config_digest
        || spec.session_id != record.session_id
        || spec.run_id != record.run_id
        || successor.is_some_and(|next| {
            next.run.spec.resources != spec.resources
                || next.run.spec.session_id != spec.session_id
                || next.run.spec.run_id == spec.run_id
        })
    {
        return None;
    }
    let projection = stored.validate().ok()?;
    if !matches!(projection.phase, GenericCheckpointPhase::Terminal) {
        return None;
    }
    let mut records = stored.records.iter().rev();
    let (id, observation) = records.find_map(|r| match &r.payload {
        GenericCheckpointEvent::ModelAttemptObserved {
            request_id,
            observation,
            ..
        } => Some((request_id, observation)),
        _ => None,
    })?;
    if id != request_id
        || observation.finish_reason != ModelFinishReason::Stop
        || !observation.tool_calls.is_empty()
        || observation.usage != *usage
        || observation.assistant_content() != message.content
    {
        return None;
    }
    let context = records.find_map(|r| match &r.payload {
        GenericCheckpointEvent::ModelAttemptStarted {
            request_id: id,
            context,
            ..
        } if id == request_id => Some(context),
        _ => None,
    })?;
    if context.through_session_seq >= record.session_seq {
        return None;
    }
    Some(PriorTurn {
        anchor: projection.observed_prefix,
        tests: context.into(),
    })
}
