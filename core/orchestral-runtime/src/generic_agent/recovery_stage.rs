use super::*;

pub(super) fn checkpoint_recovery_events(
    stored: &StoredGenericAgentRun,
) -> Result<Vec<AgentEventDraft>, AgentProtocolError> {
    let mut events = Vec::new();
    for record in &stored.records {
        match &record.payload {
            GenericCheckpointEvent::ProviderEventsCommitted { events: committed } => {
                events.extend(committed.iter().cloned());
            }
            GenericCheckpointEvent::CommandCommitted {
                command, outcome, ..
            } => {
                events.push(
                    ProviderCommandDisposition {
                        command_id: command.command_id.clone(),
                        run_id: command.run_id.clone(),
                        outcome: outcome.clone(),
                        duplicate: false,
                    }
                    .to_event_draft()?,
                );
            }
            GenericCheckpointEvent::LoopBoundaryCommitted { .. }
            | GenericCheckpointEvent::ModelAttemptStarted { .. }
            | GenericCheckpointEvent::ModelRetryScheduled { .. }
            | GenericCheckpointEvent::ModelContextRejected { .. }
            | GenericCheckpointEvent::ModelAttemptObserved { .. }
            | GenericCheckpointEvent::DraftReviewStarted { .. }
            | GenericCheckpointEvent::DraftReviewObserved { .. }
            | GenericCheckpointEvent::WorkflowAttemptStarted { .. } => {}
        }
    }
    Ok(events)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn stage_observed_recovery(
    inner: Arc<GenericInner>,
    stored: StoredGenericAgentRun,
    boundary: GenericLoopBoundary,
    round: u64,
    request_id: ModelRequestId,
    request_digest: Digest,
    observation: GenericModelObservation,
    recovery_events: Vec<AgentEventDraft>,
) -> Result<AgentRecovery, AgentProtocolError> {
    if !matches!(
        observation.finish_reason,
        ModelFinishReason::ToolCalls | ModelFinishReason::Stop
    ) || observation.tool_calls.is_empty()
        || observation.tool_calls.iter().any(|call| !call.ended)
    {
        return Err(AgentProtocolError::new(
            AgentProtocolErrorCode::Unsupported,
            "observed model recovery requires complete Tool calls",
        ).with_details(serde_json::json!({"boundary":"model_attempt_observed","round":round,"request_id":request_id})));
    }
    // An observation is durable before live continuation checks. Reapply
    // them before staging any action, including approvals and workflows.
    let request = &stored.registration.request;
    let mut usage = boundary.usage.clone();
    if let Some(observed) = &observation.usage {
        merge_usage(&mut usage, observed.clone());
    }
    let steps = inner
        .config
        .continuation
        .effective_model_steps(request.run.spec.limits.max_model_steps);
    let reserved = stored
        .records
        .iter()
        .rev()
        .find_map(|record| match &record.payload {
            GenericCheckpointEvent::ModelAttemptStarted {
                round: started,
                context,
                ..
            } if *started == round => Some(context.reserve_review_step),
            _ => None,
        })
        .unwrap_or(false);
    if review_draft_step(steps, round, reserved)
        || pending_output_recovery(&stored, round, boundary.tool_call_count)
            .is_some_and(OutputRecovery::text_only)
    {
        return Err(AgentProtocolError::new(
            AgentProtocolErrorCode::Unsupported,
            "a text-only draft cannot authorize a recovered Tool call",
        ));
    }
    if let Some(limit) = continuation_limit(&inner.config, request, &usage, round, steps) {
        return stage_loop_recovery(
            inner,
            stored,
            boundary,
            recovery_events,
            GenericRecoveryContinuation::LimitReached {
                round,
                request_id,
                request_digest,
                response: observation.response,
                usage,
                limit,
            },
        );
    }
    // A crash after observing the model can precede live preflight. A
    // denial in this very batch is recovered with its own request below.
    // A prior denial must keep a new effect out of the dispatch path.
    let prior = recovery_events
        .iter()
        .position(|event| {
            let AgentEvent::RequestOpened { request } = &event.payload else {
                return false;
            };
            observation.tool_calls.iter().any(|call| {
                request.request_id
                    == approval_request_id(stored.registration.run_id(), round, &call.call_id)
            })
        })
        .unwrap_or(recovery_events.len());
    if approval_denied(&recovery_events[..prior]) {
        if let Some(failure) = restricted_batch(
            &inner,
            observation.tool_calls.iter().map(|call| call.name.as_str()),
        ) {
            return stage_interrupted_model_recovery(
                inner,
                stored,
                round,
                request_id,
                recovery_events,
                InterruptedModel::Batch(Box::new((observation, Some(failure)))),
            );
        }
    }
    let unknown_single = observation.tool_calls.len() == 1
        && recovery_batch::unknown_call(&inner, &observation).is_some();
    let call = if observation.tool_calls.len() == 1 && !unknown_single {
        observation.tool_calls[0].clone()
    } else {
        let has_skill = observation
            .tool_calls
            .iter()
            .any(|call| call.name == SKILL_READ_TOOL_NAME);
        if observation
            .tool_calls
            .iter()
            .any(|call| call.name == WORKFLOW_TOOL_NAME)
        {
            return Err(AgentProtocolError::new(
                AgentProtocolErrorCode::Unsupported,
                "interrupted batch contains a Workflow boundary",
            ));
        }
        // A blocking interaction suspends serial dispatch. Only reattach a
        // request that was actually opened in this attempt.
        let control = recovery_events.iter().rev().find_map(|event| {
            let AgentEvent::RequestOpened { request } = &event.payload else {
                return None;
            };
            observation.tool_calls.iter().find(|call| {
                let id = if call.name == REQUEST_INPUT_TOOL_NAME {
                    input_request_id(stored.registration.run_id(), round, &call.call_id)
                } else {
                    approval_request_id(stored.registration.run_id(), round, &call.call_id)
                };
                request.request_id == id
            })
        });
        // A Skill load cannot be replayed as a normal Tool. Only a rejected
        // batch with no interaction may reach the journal-only reconciler.
        if has_skill && control.is_some() {
            return Err(AgentProtocolError::new(
                AgentProtocolErrorCode::Unsupported,
                "interrupted batch contains a Skill interaction",
            ));
        }
        let Some(control) = control else {
            let (_, queued, pending) =
                reconstruct_recovery_commands(&stored.records, &recovery_events)?;
            if !queued.is_empty() || !pending.is_empty() {
                return Err(AgentProtocolError::new(
                    AgentProtocolErrorCode::Unsupported,
                    "interrupted Tool batch requires reconciliation of pending controls",
                ));
            }
            return stage_interrupted_model_recovery(
                inner,
                stored,
                round,
                request_id,
                recovery_events,
                InterruptedModel::Batch(Box::new((observation, None))),
            );
        };
        control.clone()
    };
    let pending_call = PendingModelToolCall {
        call_id: call.call_id.clone(),
        name: call.name.clone(),
        arguments: call.arguments.clone(),
        extensions: call.extensions.clone(),
        ended: call.ended,
    };
    let arguments = parse_tool_arguments(&pending_call).map_err(observed_recovery_error)?;
    if call.name != REQUEST_INPUT_TOOL_NAME {
        if call.name == SKILL_READ_TOOL_NAME {
            return stage_skill_recovery(
                inner,
                stored,
                boundary,
                round,
                request_id,
                request_digest,
                observation,
                call,
                arguments,
                recovery_events,
            );
        }
        if call.name == WORKFLOW_TOOL_NAME {
            return stage_workflow_recovery(
                inner,
                stored,
                boundary,
                round,
                request_id,
                request_digest,
                observation,
                call,
                arguments,
                recovery_events,
            );
        }
        let approval_id = approval_request_id(stored.registration.run_id(), round, &call.call_id);
        let has_approval_interaction = recovery_events.iter().any(|event| match &event.payload {
            AgentEvent::RequestOpened { request } => request.request_id == approval_id,
            AgentEvent::RequestResolved { request_id, .. } => request_id == &approval_id,
            _ => false,
        });
        return if has_approval_interaction {
            stage_approval_recovery(
                inner,
                stored,
                boundary,
                round,
                request_id,
                request_digest,
                observation,
                call,
                arguments,
                recovery_events,
            )
        } else {
            stage_tool_recovery(
                inner,
                stored,
                boundary,
                round,
                request_id,
                request_digest,
                observation,
                call,
                arguments,
                recovery_events,
            )
        };
    }
    let prompt = parse_input_request(arguments.clone()).map_err(observed_recovery_error)?;
    let input_request_id = input_request_id(stored.registration.run_id(), round, &call.call_id);
    let expected_request = PendingRequest {
        request_id: input_request_id.clone(),
        blocking: true,
        payload: PendingRequestPayload::Input {
            prompt: vec![Content::text(prompt.clone())],
            input_schema: None,
        },
    };
    let mut request_open = false;
    let mut resolved_response = None;
    for event in recovery_batch::interaction_tail(&stored, &recovery_events, &input_request_id)? {
        match &event.payload {
            AgentEvent::RequestOpened { request } if request.request_id == input_request_id => {
                if request_open || request != &expected_request {
                    return Err(AgentProtocolError::new(
                        AgentProtocolErrorCode::InvalidDigest,
                        "recovered input request does not match its observed model call",
                    ));
                }
                request_open = true;
            }
            AgentEvent::RequestResolved {
                request_id,
                resolution,
                ..
            } if request_id == &input_request_id => {
                if !request_open
                    || resolved_response.is_some()
                    || !matches!(resolution, RequestResolution::Input { .. })
                {
                    return Err(AgentProtocolError::new(
                        AgentProtocolErrorCode::InvalidDigest,
                        "recovered input resolution does not match its pending request",
                    ));
                }
                let command_id = event.causation_id.clone().ok_or_else(|| {
                    AgentProtocolError::new(
                        AgentProtocolErrorCode::InvalidDigest,
                        "recovered input resolution has no causating command",
                    )
                })?;
                resolved_response = Some(InputResponse {
                    command_id,
                    resolution: resolution.clone(),
                });
            }
            AgentEvent::RequestOpened { .. }
            | AgentEvent::RequestResolved { .. }
            | AgentEvent::RequestClosed { .. } => {
                return Err(AgentProtocolError::new(
                    AgentProtocolErrorCode::InvalidDigest,
                    "recovered interaction crossed the observed input request boundary",
                ));
            }
            _ => {}
        }
    }
    if let Some(response) = &resolved_response {
        validate_recovered_input_resolution(&stored.records, &input_request_id, response)?;
    }
    stage_loop_recovery(
        inner,
        stored,
        boundary,
        recovery_events,
        GenericRecoveryContinuation::Input {
            round,
            request_id,
            request_digest,
            observation,
            call,
            arguments,
            prompt,
            request_open,
            committed_response: None,
            resolved_response,
            response: None,
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn stage_workflow_recovery(
    inner: Arc<GenericInner>,
    stored: StoredGenericAgentRun,
    boundary: GenericLoopBoundary,
    round: u64,
    request_id: ModelRequestId,
    request_digest: Digest,
    observation: GenericModelObservation,
    call: GenericObservedToolCall,
    arguments: serde_json::Value,
    recovery_events: Vec<AgentEventDraft>,
) -> Result<AgentRecovery, AgentProtocolError> {
    if recovery_events.iter().any(|event| {
        matches!(
            &event.payload,
            AgentEvent::RequestOpened { .. }
                | AgentEvent::RequestResolved { .. }
                | AgentEvent::RequestClosed { .. }
        )
    }) {
        return Err(AgentProtocolError::new(
            AgentProtocolErrorCode::InvalidDigest,
            "recovered Workflow crossed an interaction boundary",
        ));
    }
    stage_loop_recovery(
        inner,
        stored,
        boundary,
        recovery_events,
        GenericRecoveryContinuation::Workflow {
            round,
            request_id,
            request_digest,
            observation,
            call,
            arguments,
            recovery_replay: false,
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn stage_started_workflow_recovery(
    inner: Arc<GenericInner>,
    stored: StoredGenericAgentRun,
    boundary: GenericLoopBoundary,
    round: u64,
    request_id: ModelRequestId,
    request_digest: Digest,
    observation: GenericModelObservation,
    call_id: ModelToolCallId,
    arguments_digest: Digest,
    recovery_events: Vec<AgentEventDraft>,
) -> Result<AgentRecovery, AgentProtocolError> {
    let call = observation
        .tool_calls
        .iter()
        .find(|call| call.call_id == call_id)
        .cloned()
        .ok_or_else(|| {
            AgentProtocolError::new(
                AgentProtocolErrorCode::InvalidDigest,
                "Workflow start fence has no matching observed model call",
            )
        })?;
    if call.name != WORKFLOW_TOOL_NAME
        || !call.ended
        || Digest::sha256(call.arguments.as_bytes()) != arguments_digest
    {
        return Err(AgentProtocolError::new(
            AgentProtocolErrorCode::InvalidDigest,
            "Workflow start fence differs from its observed model call",
        ));
    }
    let arguments = parse_tool_arguments(&PendingModelToolCall {
        call_id: call.call_id.clone(),
        name: call.name.clone(),
        arguments: call.arguments.clone(),
        extensions: call.extensions.clone(),
        ended: call.ended,
    })
    .map_err(observed_recovery_error)?;
    let recovered_output = recovered_workflow_output(
        stored.registration.run_id(),
        round,
        &call.call_id,
        &recovery_events,
    )?;
    let Some((workflow_event_id, outcome)) = recovered_output else {
        let workflow = inner
            .tools
            .as_ref()
            .and_then(|tools| tools.workflow.as_ref())
            .ok_or_else(|| {
                AgentProtocolError::new(
                    AgentProtocolErrorCode::InvalidDigest,
                    "recovered Workflow call has no bound execution strategy",
                )
            })?;
        if !workflow.supports_recovery_replay() {
            return Err(AgentProtocolError::new(
                AgentProtocolErrorCode::Unsupported,
                "Workflow execution contract does not support deterministic recovery replay",
            )
            .with_details(serde_json::json!({
                "boundary": "workflow_attempt_open",
                "round": round,
                "request_id": request_id,
                "call_id": call_id,
            })));
        }
        return stage_loop_recovery(
            inner,
            stored,
            boundary,
            recovery_events,
            GenericRecoveryContinuation::Workflow {
                round,
                request_id,
                request_digest,
                observation,
                call,
                arguments,
                recovery_replay: true,
            },
        );
    };
    let tool_call_limit = inner
        .config
        .continuation
        .effective_tool_calls(stored.registration.request.run.spec.limits.max_tool_calls);
    let durable_count = reserve_tool_call(boundary.tool_call_count, tool_call_limit)
        .and_then(|outer| reserve_tool_calls(outer, outcome.tool_calls, tool_call_limit));
    if durable_count.is_err() {
        return Err(AgentProtocolError::new(
            AgentProtocolErrorCode::InvalidDigest,
            "durable Workflow output exceeds the Run Tool call limit",
        ));
    }
    stage_loop_recovery(
        inner,
        stored,
        boundary,
        recovery_events,
        GenericRecoveryContinuation::WorkflowOutput {
            round,
            request_id,
            request_digest,
            observation,
            call,
            arguments,
            outcome,
            workflow_event_id,
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn stage_skill_recovery(
    inner: Arc<GenericInner>,
    stored: StoredGenericAgentRun,
    boundary: GenericLoopBoundary,
    round: u64,
    request_id: ModelRequestId,
    request_digest: Digest,
    observation: GenericModelObservation,
    call: GenericObservedToolCall,
    arguments: serde_json::Value,
    recovery_events: Vec<AgentEventDraft>,
) -> Result<AgentRecovery, AgentProtocolError> {
    if recovery_events.iter().any(|event| {
        matches!(
            &event.payload,
            AgentEvent::RequestOpened { .. }
                | AgentEvent::RequestResolved { .. }
                | AgentEvent::RequestClosed { .. }
        )
    }) {
        return Err(AgentProtocolError::new(
            AgentProtocolErrorCode::InvalidDigest,
            "recovered Skill load crossed an interaction boundary",
        ));
    }
    stage_loop_recovery(
        inner,
        stored,
        boundary,
        recovery_events,
        GenericRecoveryContinuation::Skill {
            round,
            request_id,
            request_digest,
            observation,
            call,
            arguments,
            recovered_observation: None,
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn stage_tool_recovery(
    inner: Arc<GenericInner>,
    stored: StoredGenericAgentRun,
    boundary: GenericLoopBoundary,
    round: u64,
    request_id: ModelRequestId,
    request_digest: Digest,
    observation: GenericModelObservation,
    call: GenericObservedToolCall,
    arguments: serde_json::Value,
    recovery_events: Vec<AgentEventDraft>,
) -> Result<AgentRecovery, AgentProtocolError> {
    if recovery_events.iter().any(|event| {
        matches!(
            &event.payload,
            AgentEvent::RequestOpened { .. }
                | AgentEvent::RequestResolved { .. }
                | AgentEvent::RequestClosed { .. }
        )
    }) {
        return Err(AgentProtocolError::new(
            AgentProtocolErrorCode::InvalidDigest,
            "recovered direct Tool crossed an interaction boundary",
        ));
    }
    stage_loop_recovery(
        inner,
        stored,
        boundary,
        recovery_events,
        GenericRecoveryContinuation::Tool {
            round,
            request_id,
            request_digest,
            observation,
            call,
            arguments,
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn stage_approval_recovery(
    inner: Arc<GenericInner>,
    stored: StoredGenericAgentRun,
    boundary: GenericLoopBoundary,
    round: u64,
    request_id: ModelRequestId,
    request_digest: Digest,
    observation: GenericModelObservation,
    call: GenericObservedToolCall,
    arguments: serde_json::Value,
    recovery_events: Vec<AgentEventDraft>,
) -> Result<AgentRecovery, AgentProtocolError> {
    let approval_request_id =
        approval_request_id(stored.registration.run_id(), round, &call.call_id);
    let mut opened_request = None;
    let mut resolved_response = None;
    for event in recovery_batch::interaction_tail(&stored, &recovery_events, &approval_request_id)?
    {
        match &event.payload {
            AgentEvent::RequestOpened { request } if request.request_id == approval_request_id => {
                if opened_request.is_some()
                    || !request.blocking
                    || !matches!(request.payload, PendingRequestPayload::Approval { .. })
                {
                    return Err(AgentProtocolError::new(
                        AgentProtocolErrorCode::InvalidDigest,
                        "recovered approval request is not a unique blocking request",
                    ));
                }
                opened_request = Some(request.clone());
            }
            AgentEvent::RequestResolved {
                request_id: resolved,
                resolution,
                ..
            } if resolved == &approval_request_id => {
                if opened_request.is_none()
                    || resolved_response.is_some()
                    || !matches!(resolution, RequestResolution::Approval { .. })
                {
                    return Err(AgentProtocolError::new(
                        AgentProtocolErrorCode::InvalidDigest,
                        "recovered approval resolution does not match its pending request",
                    ));
                }
                let command_id = event.causation_id.clone().ok_or_else(|| {
                    AgentProtocolError::new(
                        AgentProtocolErrorCode::InvalidDigest,
                        "recovered approval resolution has no causating command",
                    )
                })?;
                resolved_response = Some(recovered_approval_response(
                    &stored.records,
                    &approval_request_id,
                    &command_id,
                    resolution,
                )?);
            }
            AgentEvent::RequestOpened { .. }
            | AgentEvent::RequestResolved { .. }
            | AgentEvent::RequestClosed { .. } => {
                return Err(AgentProtocolError::new(
                    AgentProtocolErrorCode::InvalidDigest,
                    "recovered interaction crossed the observed approval request boundary",
                ));
            }
            _ => {}
        }
    }
    let request = opened_request.ok_or_else(|| {
        AgentProtocolError::new(
            AgentProtocolErrorCode::Unsupported,
            "observed effect Tool recovery currently requires a durable approval request",
        )
    })?;
    stage_loop_recovery(
        inner,
        stored,
        boundary,
        recovery_events,
        GenericRecoveryContinuation::Approval {
            round,
            request_id,
            request_digest,
            observation,
            call,
            arguments,
            request,
            binding: None,
            committed_response: None,
            resolved_response,
            response: None,
        },
    )
}

pub(super) async fn prepare_recovered_tool(
    inner: &GenericInner,
    request: &AgentStartRequest,
    call: &GenericObservedToolCall,
    arguments: &serde_json::Value,
    model_messages: &[ModelMessage],
    cancellation: CancellationToken,
) -> Result<GuardedToolResult, AgentFailure> {
    let tools = inner.tools.as_ref().ok_or_else(|| {
        agent_failure(
            "tool_runtime_unavailable",
            "recovered Tool call has no bound Tool Runtime",
            false,
        )
    })?;
    let tool_id = tools
        .runtime
        .resolve_tool_id(&call.name)
        .map_err(|error| {
            agent_failure(
                "tool_runtime_unavailable",
                format!("recovered Tool catalog is unavailable: {error}"),
                true,
            )
        })?
        .ok_or_else(|| {
            agent_failure(
                "tool_not_found",
                "recovered Tool is no longer registered",
                false,
            )
        })?;
    let run_id = &request.run.spec.run_id;
    effect_guard::UnresolvedEffects::load(inner, request)
        .await?
        .check(tools.runtime.as_ref(), &call.name, arguments)
        .await?;
    // Activation has already rebuilt and verified the original model request
    // digest. An unprepared call may use only reads in that exact request;
    // an existing Prepared effect keeps its persisted resolution instead.
    let observations = tools
        .runtime
        .freeze_model_observations(
            run_id,
            &crate::tool_runtime::ModelToolObservations::from_messages(model_messages),
            &[ToolCallId::new(call.call_id.as_str())],
        )
        .await
        .map_err(|error| {
            agent_failure(
                "tool_observation_unavailable",
                format!("Recovered Tool read evidence could not be verified: {error:?}"),
                false,
            )
        })?;
    Ok(tools
        .runtime
        .invoke_with_observations(
            ToolInvocation {
                run_id: run_id.clone(),
                call_id: ToolCallId::new(call.call_id.as_str()),
                tool_id,
                arguments: arguments.clone(),
            },
            tools.run_grant.clone(),
            None,
            cancellation,
            CancellationToken::new(),
            &observations,
        )
        .await)
}

pub(super) async fn recover_committed_tool_outcome(
    inner: &GenericInner,
    run_id: &RunId,
    call: &GenericObservedToolCall,
    arguments: &serde_json::Value,
) -> Result<ToolOutcome, AgentProtocolError> {
    let tools = inner.tools.as_ref().ok_or_else(|| {
        AgentProtocolError::new(
            AgentProtocolErrorCode::InvalidDigest,
            "recovered Tool exchange has no bound Tool Runtime",
        )
    })?;
    let tool_id = tools
        .runtime
        .resolve_tool_id(&call.name)
        .map_err(|error| {
            AgentProtocolError::new(
                AgentProtocolErrorCode::ProviderUnavailable,
                format!("recovered Tool catalog is unavailable: {error}"),
            )
            .with_retryable(true)
        })?
        .ok_or_else(|| {
            AgentProtocolError::new(
                AgentProtocolErrorCode::InvalidDigest,
                "recovered Tool is no longer registered",
            )
        })?;
    let recovered = tools
        .runtime
        .recover_outcome(
            ToolInvocation {
                run_id: run_id.clone(),
                call_id: ToolCallId::new(call.call_id.as_str()),
                tool_id,
                arguments: arguments.clone(),
            },
            tools.run_grant.clone(),
        )
        .await
        .map_err(|error| {
            AgentProtocolError::new(
                AgentProtocolErrorCode::InvalidDigest,
                "durable Tool effect cannot validate the recovered Session exchange",
            )
            .with_details(serde_json::json!({
                "code": error.code,
                "message": error.message,
            }))
        })?;
    recovered.ok_or_else(|| {
        AgentProtocolError::new(
            AgentProtocolErrorCode::InvalidDigest,
            "Session Tool exchange has no durable Tool outcome",
        )
    })
}
