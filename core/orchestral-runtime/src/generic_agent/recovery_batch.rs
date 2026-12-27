//! Close an interrupted direct Tool batch from journal evidence only.
//! No executor, approval, or model may run on this path.
use super::*;
use orchestral_core::tool_effect::{ToolEffectKey, ToolEffectPhase};

pub(super) fn unknown_call(
    inner: &GenericInner,
    observation: &GenericModelObservation,
) -> Option<AgentFailure> {
    let tools = inner.tools.as_ref()?;
    observation
        .tool_calls
        .iter()
        .find(|call| {
            !matches!(
                call.name.as_str(),
                SKILL_READ_TOOL_NAME | WORKFLOW_TOOL_NAME | REQUEST_INPUT_TOOL_NAME
            ) && matches!(tools.runtime.resolve_tool_id(&call.name), Ok(None))
        })
        .map(|call| unknown_tool(&call.name))
}

pub(super) async fn reconcile(
    inner: &GenericInner,
    registration: &GenericAgentRunRegistration,
    round: u64,
    request_id: &ModelRequestId,
    observation: GenericModelObservation,
    rejection: Option<AgentFailure>,
) -> Result<(), AgentProtocolError> {
    let request = &registration.request;
    let run_id = &request.run.spec.run_id;
    let skills = resolve_recovery_skill_binding(inner, registration)?;
    let definitions = model_definitions_for_run(inner, skills.is_some());
    replay_started_context(inner, request, &definitions, skills.as_deref(), round)
        .await
        .map_err(session_context_recovery_error)?;
    let batch = collect(inner, run_id, round, &observation, None, &[]).await?;
    let mut messages = batch.messages;
    // A preflight rejection can be durable before its loop boundary. Rebuild
    // the exact rejection only if no sibling has a recorded invocation.
    let failure = if batch.count == 0 {
        match rejection.or_else(|| unknown_call(inner, &observation)) {
            Some(failure) => Some(failure),
            None => batch_policy::batch_argument_failure(
                inner,
                batch_policy::tool_arguments(&messages.0),
            )
            .map_err(tool_runtime_error)?,
        }
    } else {
        None
    };
    let skill_events: BTreeSet<_> = observation
        .tool_calls
        .iter()
        .filter(|call| call.name == SKILL_READ_TOOL_NAME)
        .map(|call| skill_load_event_id(run_id, round, &call.call_id))
        .collect();
    if !skill_events.is_empty() {
        // Only a preflight rejection is reconstructible without replaying a
        // Skill boundary. A load in this round contradicts that rejection.
        let records = inner
            .session_journal
            .load_checked_session(&request.run.spec.session_id)
            .await
            .map_err(|error| session_context_recovery_error(SessionContextError::Journal(error)))?;
        if failure.is_none()
            || records
                .iter()
                .any(|record| skill_events.contains(&record.event_id))
        {
            return Err(AgentProtocolError::new(
                AgentProtocolErrorCode::Unsupported,
                "cannot reconcile an interrupted Skill batch with possible effects",
            ));
        }
    }
    if let Some(failure) = failure {
        messages.1.content = observation
            .tool_calls
            .iter()
            .map(|call| rejected_call(&call.call_id, &failure))
            .collect();
    }
    let retained_artifacts = batch.artifacts;
    let committed = recovered_tool_exchange_committed(
        inner,
        request,
        round,
        request_id,
        Some(&messages),
        &retained_artifacts,
        observation.usage.as_ref(),
    )
    .await?;
    for (call, message) in batch.unknown {
        append_effect_uncertainty(inner, request, round, &call.call_id, &call.name, &message)
            .await
            .map_err(observed_recovery_error)?;
    }
    if committed.is_none() {
        append_session_event(
            inner,
            AgentSessionEventDraft {
                event_id: AgentSessionEventId::new(format!(
                    "generic-{}-tool-exchange-{round}",
                    run_id.as_str()
                )),
                session_id: request.run.spec.session_id.clone(),
                run_id: run_id.clone(),
                payload: AgentSessionEvent::ToolExchangeCommitted {
                    request_id: request_id.clone(),
                    assistant: messages.0,
                    tool: messages.1,
                    retained_artifacts,
                    usage: observation.usage,
                },
            },
        )
        .await
        .map_err(observed_recovery_error)?;
    }
    Ok(())
}

/// Earlier fully resolved requests belong to the replayed prefix. They
/// cannot authorize the current interaction or replace its response.
pub(super) fn interaction_tail<'a>(
    stored: &StoredGenericAgentRun,
    events: &'a [AgentEventDraft],
    target: &RequestId,
) -> Result<&'a [AgentEventDraft], AgentProtocolError> {
    let mut open = None;
    for (index, event) in events.iter().enumerate() {
        match &event.payload {
            AgentEvent::RequestOpened { request } if open.is_none() => {
                if &request.request_id == target {
                    return Ok(&events[index..]);
                }
                open = Some(&request.request_id);
            }
            AgentEvent::RequestResolved {
                request_id,
                resolution,
                ..
            } if open == Some(request_id) => {
                let command_id = event.causation_id.as_ref().ok_or_else(|| {
                    AgentProtocolError::new(
                        AgentProtocolErrorCode::InvalidDigest,
                        "earlier response has no command",
                    )
                })?;
                match resolution {
                    RequestResolution::Input { .. } => validate_recovered_input_resolution(
                        &stored.records,
                        request_id,
                        &InputResponse {
                            command_id: command_id.clone(),
                            resolution: resolution.clone(),
                        },
                    )?,
                    RequestResolution::Approval { .. } => {
                        recovered_approval_response(
                            &stored.records,
                            request_id,
                            command_id,
                            resolution,
                        )?;
                    }
                    _ => {
                        return Err(AgentProtocolError::new(
                            AgentProtocolErrorCode::InvalidDigest,
                            "unexpected earlier request resolution",
                        ))
                    }
                }
                open = None;
            }
            AgentEvent::RequestOpened { .. }
            | AgentEvent::RequestResolved { .. }
            | AgentEvent::RequestClosed { .. } => {
                return Err(AgentProtocolError::new(
                    AgentProtocolErrorCode::InvalidDigest,
                    "recovered request crossed an unresolved interaction",
                ))
            }
            _ => {}
        }
    }
    if open.is_some() {
        return Err(AgentProtocolError::new(
            AgentProtocolErrorCode::InvalidDigest,
            "another interaction remains open",
        ));
    }
    Ok(&[])
}

pub(super) struct Batch {
    messages: (ModelMessage, ModelMessage),
    artifacts: Vec<ArtifactRefWithDigest>,
    slot: Option<usize>,
    pub(super) count: u64,
    unknown: Vec<(GenericObservedToolCall, String)>,
}

/// Restore the original call order and fill exactly the open interaction's
/// slot. Use the same reconstruction for verification and for first commit.
pub(super) fn expand(
    batch: Option<&Batch>,
    messages: &mut (ModelMessage, ModelMessage),
    artifacts: &mut Vec<ArtifactRefWithDigest>,
) {
    let Some(batch) = batch else { return };
    let result = messages.1.content.remove(0);
    *messages = batch.messages.clone();
    messages
        .1
        .content
        .insert(batch.slot.expect("interactive batch has a slot"), result);
    artifacts.extend(batch.artifacts.iter().cloned());
    artifacts.sort_by(|a, b| a.artifact_ref.as_str().cmp(b.artifact_ref.as_str()));
    artifacts.dedup_by(|a, b| a.artifact_ref == b.artifact_ref);
}

pub(super) async fn collect(
    inner: &GenericInner,
    run_id: &RunId,
    round: u64,
    observation: &GenericModelObservation,
    focus: Option<&ModelToolCallId>,
    events: &[AgentEventDraft],
) -> Result<Batch, AgentProtocolError> {
    let mut assistant = ModelMessage {
        role: ModelRole::Assistant,
        content: observation.assistant_content(),
    };
    let mut tool = ModelMessage {
        role: ModelRole::Tool,
        content: Vec::new(),
    };
    let mut artifacts = BTreeMap::new();
    let mut unknown = Vec::new();
    let mut count = 0;
    let mut slot = None;
    for (index, call) in observation.tool_calls.iter().enumerate() {
        let arguments = parse_tool_arguments(&PendingModelToolCall {
            call_id: call.call_id.clone(),
            name: call.name.clone(),
            arguments: call.arguments.clone(),
            extensions: call.extensions.clone(),
            ended: call.ended,
        })
        .map_err(observed_recovery_error)?;
        assistant.content.push(ModelContent::ToolCall {
            call_id: call.call_id.clone(),
            name: call.name.clone(),
            arguments: arguments.clone(),
            extensions: call.extensions.clone(),
        });
        if focus == Some(&call.call_id) {
            slot = Some(index);
            continue;
        }
        let input = call.name == REQUEST_INPUT_TOOL_NAME;
        let request_id = if input {
            input_request_id(run_id, round, &call.call_id)
        } else {
            approval_request_id(run_id, round, &call.call_id)
        };
        let resolution = events.iter().find_map(|event| match &event.payload {
            AgentEvent::RequestResolved {
                request_id: id,
                resolution,
                ..
            } if *id == request_id => Some(resolution),
            _ => None,
        });
        if let (true, Some(response)) = (input, resolution) {
            tool.content.push(ModelContent::ToolResult {
                call_id: call.call_id.clone(),
                result: input_resolution_result(response).map_err(observed_recovery_error)?,
                is_error: false,
            });
            continue;
        }
        let key = ToolEffectKey::new(run_id.clone(), ToolCallId::new(call.call_id.as_str()));
        let effect = match &inner.tools {
            Some(tools) if !input => tools.runtime.inspect_effect(&key).await.map_err(|error| {
                AgentProtocolError::new(AgentProtocolErrorCode::InvalidDigest, error.to_string())
            })?,
            _ => None,
        };
        if effect.is_some() || (!input && slot.is_none() && focus.is_some()) {
            count += 1;
        }
        // No effect record also covers rejection before preparation. Never
        // invent a successful result, and never dispatch a missing sibling.
        let outcome = if matches!(
            resolution,
            Some(RequestResolution::Approval {
                decision: ApprovalDecision::Deny,
                ..
            })
        ) {
            denied_outcome()
        } else if effect.is_none_or(|effect| matches!(effect.phase, ToolEffectPhase::Prepared)) {
            undispatched_outcome()
        } else {
            recover_committed_tool_outcome(inner, run_id, call, &arguments).await?
        };
        if let ToolOutcome::UnknownEffect { message } = &outcome {
            unknown.push((call.clone(), message.clone()));
        }
        for artifact in retained_artifacts_for_outcome(&outcome) {
            artifacts.insert(artifact.artifact_ref.as_str().to_owned(), artifact);
        }
        let (result, is_error) =
            recovered_model_tool_result(inner, run_id, call, &arguments, outcome)?;
        tool.content.push(ModelContent::ToolResult {
            call_id: call.call_id.clone(),
            result,
            is_error,
        });
    }
    if focus.is_some() && (slot.is_none() || !unknown.is_empty()) {
        return Err(AgentProtocolError::new(
            AgentProtocolErrorCode::InvalidDigest,
            "cannot resume interaction with missing call or unresolved sibling effects",
        ));
    }
    Ok(Batch {
        messages: (assistant, tool),
        artifacts: artifacts.into_values().collect(),
        slot,
        count,
        unknown,
    })
}
