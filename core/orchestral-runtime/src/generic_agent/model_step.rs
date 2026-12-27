use super::context_recovery::{commit_context_recovery, context_recovery_for_run};
use super::model_retry::ModelStartFailure;
use super::*;

pub(super) struct ModelRunExecution {
    pub(super) inner: Arc<GenericInner>,
    pub(super) request: AgentStartRequest,
    pub(super) user_message: ModelMessage,
    pub(super) model_messages: Vec<ModelMessage>,
    pub(super) model_tools: Vec<ModelToolDefinition>,
    pub(super) run_skills: Option<Arc<SkillRuntime>>,
    pub(super) seed: GenericExecutionSeed,
    pub(super) cancellation: CancellationToken,
    pub(super) steer_updates: watch::Receiver<u64>,
}

pub(super) async fn execute_model_run(execution: ModelRunExecution) {
    let ModelRunExecution {
        inner,
        request,
        user_message,
        mut model_messages,
        model_tools,
        run_skills,
        seed,
        cancellation,
        mut steer_updates,
    } = execution;
    let run_id = request.run.spec.run_id.clone();
    let GenericExecutionSeed {
        run_started,
        next_model_round,
        mut total_usage,
        mut tool_call_count,
        mut last_response,
        mut supporting_event_ids,
    } = seed;
    let started_event_id = AgentEventId::new(format!("generic-{}-started", run_id.as_str()));
    if !run_started
        && !publish_durable(
            &inner,
            &run_id,
            AgentEventDraft {
                event_id: started_event_id.clone(),
                run_id: run_id.clone(),
                causation_id: None,
                source_fingerprint: None,
                payload: AgentEvent::RunStarted,
            },
        )
    {
        return;
    }
    if !supporting_event_ids.contains(&started_event_id) {
        supporting_event_ids.push(started_event_id.clone());
    }
    if cancellation.is_cancelled() {
        emit_cancel(&inner, &request, &user_message);
        return;
    }

    let records = match inner
        .session_journal
        .load_checked_session(&request.run.spec.session_id)
        .await
    {
        Ok(records) => records,
        Err(error) => {
            emit_failure(
                &inner,
                &request,
                &user_message,
                session_journal_failure(error),
            );
            return;
        }
    };
    let unresolved = effect_guard::UnresolvedEffects::from_records(&records);
    let mut reports = inner.config.verification.is_none().then(|| {
        test_reports::CommandEvidence::continuing(inherited_tests(
            &inner,
            &request,
            &records,
            run_started,
        ))
    });
    drop(records);
    if run_started {
        if let Some(reports) = &mut reports {
            reports.restore(&inner, &request, &cancellation).await;
        }
    }
    let mut repeated_errors = RepeatedErrors::default();
    let mut corrected_unknown_tool = false;
    let model_step_limit = inner
        .config
        .continuation
        .effective_model_steps(request.run.spec.limits.max_model_steps);
    let tool_call_limit = inner
        .config
        .continuation
        .effective_tool_calls(request.run.spec.limits.max_tool_calls);
    let mut observed_prefix = match observed_prefix_for_run(&inner, &request) {
        Ok(anchor) => anchor,
        Err(error) => {
            emit_failure(&inner, &request, &user_message, session_failure(error));
            return;
        }
    };
    let mut context_recovery = match context_recovery_for_run(&inner, &request) {
        Ok(recovery) => recovery,
        Err(error) => {
            emit_failure(&inner, &request, &user_message, session_failure(error));
            return;
        }
    };
    let mut output_recovery = if next_model_round > 1 {
        match context_checkpoint(&inner, &request) {
            Ok(stored) => stored
                .as_ref()
                .and_then(|s| pending_output_recovery(s, next_model_round, tool_call_count)),
            Err(error) => {
                emit_failure(&inner, &request, &user_message, session_failure(error));
                return;
            }
        }
    } else {
        None
    };
    let mut rounds = std::iter::successors(Some(next_model_round), |round| round.checked_add(1));
    'model_rounds: while let Some(round) = rounds.next() {
        let mut has_usage =
            total_usage.input_tokens.is_some() || total_usage.output_tokens.is_some();
        if model_step_limit.is_some_and(|limit| round > limit) {
            emit_limit_reached(
                &inner,
                &request,
                last_response,
                has_usage.then_some(total_usage),
                tool_call_count,
                started_event_id,
                RunLimitKind::ModelSteps,
            );
            return;
        }
        steer_updates.borrow_and_update();
        if cancellation.is_cancelled() {
            emit_cancel(&inner, &request, &user_message);
            return;
        }
        match commit_queued_steers(&inner, &request, &mut model_messages).await {
            Ok(0) => {}
            Ok(_) => repeated_errors = RepeatedErrors::default(),
            Err(failure) => {
                emit_failure(&inner, &request, &user_message, failure);
                return;
            }
        }
        let remaining_input = match remaining_input_tokens(&request, &total_usage) {
            Ok(remaining) => remaining,
            Err(limit) => {
                emit_limit_reached(
                    &inner,
                    &request,
                    last_response,
                    has_usage.then_some(total_usage),
                    tool_call_count,
                    started_event_id,
                    limit,
                );
                return;
            }
        };
        let output_reserve = match output_reserve_tokens(&inner.config, &request, &total_usage) {
            Ok(reserve) => reserve,
            Err(limit) => {
                emit_limit_reached(
                    &inner,
                    &request,
                    last_response,
                    has_usage.then_some(total_usage),
                    tool_call_count,
                    started_event_id,
                    limit,
                );
                return;
            }
        };
        let output_reserve = context_recovery
            .as_ref()
            .and_then(|recovery| recovery.output_budget_tokens)
            .map_or(output_reserve, |cap| output_reserve.min(cap));
        let available = available_tools(&inner, &model_tools, run_restricted(&inner, &run_id));
        let reserve_review_step = reports
            .as_ref()
            .is_some_and(test_reports::CommandEvidence::reserve_review_step);
        let round_tools = RoundTools::new(
            &inner,
            &request,
            &available,
            round,
            tool_call_count,
            output_recovery,
            reserve_review_step,
        );
        let empty_test_reports = reports
            .as_ref()
            .map(test_reports::CommandEvidence::empty_reports);
        let stale_test_reports = reports
            .as_ref()
            .map(test_reports::CommandEvidence::stale_reports);
        let test_history = reports
            .as_ref()
            .map(test_reports::CommandEvidence::history)
            .unwrap_or_default();
        let project_fut = project_model_context(
            &inner,
            &request,
            &round_tools.definitions,
            run_skills.as_deref(),
            None,
            None,
            ModelContextBudget {
                empty_test_reports,
                recheck_notice: test_history.planning_notice(
                    stale_test_reports.is_some_and(|reports| !reports.is_empty()),
                    round_tools.can_plan_repair()
                        && reports
                            .as_ref()
                            .is_some_and(|r| !r.failed_reports().is_empty()),
                ),
                final_instruction: round_tools.final_instruction.as_deref(),
                step_notice: round_tools.step_notice(reserve_review_step, &test_history),
                remaining_input_tokens: remaining_input,
                input_capacity_tokens: context_recovery
                    .as_ref()
                    .and_then(|recovery| recovery.input_capacity_tokens()),
                input_compaction_target_tokens: context_recovery
                    .as_ref()
                    .and_then(|recovery| recovery.compaction_target_tokens()),
                reserved_output_tokens: Some(
                    if inner.config.minimum_output_reserve_tokens.is_some()
                        || context_recovery
                            .as_ref()
                            .is_some_and(|recovery| recovery.output_budget_tokens.is_some())
                    {
                        output_reserve
                    } else {
                        inner.config.reserved_output_tokens
                    },
                ),
                replay_all_history: None,
                observed_prefix: observed_prefix.as_ref(),
            },
        );
        let model_context = match tokio::select! {
            _ = cancellation.cancelled() => {
                emit_cancel(&inner, &request, &user_message);
                return;
            }
            result = account_summary_usage(project_fut, &mut total_usage) => result,
        } {
            Ok(context) => context,
            Err(SessionContextError::ContextOverflow { budget, .. })
                if remaining_input == Some(budget) =>
            {
                emit_limit_reached(
                    &inner,
                    &request,
                    last_response,
                    has_usage.then_some(total_usage),
                    tool_call_count,
                    started_event_id,
                    RunLimitKind::InputTokens,
                );
                return;
            }
            Err(error) => {
                emit_failure(&inner, &request, &user_message, session_failure(error));
                return;
            }
        };
        let output_reserve = context_output_cap(&inner, &model_context, output_reserve);
        has_usage |= total_usage.input_tokens.is_some() || total_usage.output_tokens.is_some();
        let dispatch_budget = match model_dispatch_budget(
            &inner.config,
            &request,
            &total_usage,
            model_context.used_input_tokens,
            output_reserve,
        ) {
            Ok(budget) => budget,
            Err(limit) => {
                emit_limit_reached(
                    &inner,
                    &request,
                    last_response,
                    has_usage.then_some(total_usage),
                    tool_call_count,
                    started_event_id,
                    limit,
                );
                return;
            }
        };
        let context_trace = model_context_trace(
            &model_context,
            inner.config.history_limit,
            LocalTestReports {
                empty: empty_test_reports,
                stale: stale_test_reports,
                failed: reports
                    .as_ref()
                    .map(test_reports::CommandEvidence::trace_failures)
                    .unwrap_or_default(),
                ambiguous: reports
                    .as_ref()
                    .map(test_reports::CommandEvidence::ambiguous_reports)
                    .unwrap_or_default(),
                reserve_review_step,
            },
            test_history,
        );
        model_messages = model_context.messages;
        let model_request = round_tools.request(
            &request,
            round,
            &model_messages,
            dispatch_budget.max_output_tokens,
        );
        if let Err(failure) =
            commit_model_attempt(&inner, &run_id, round, &model_request, &context_trace)
        {
            emit_failure(&inner, &request, &user_message, failure);
            return;
        }
        let model_cancellation = cancellation.child_token();
        publish_context_usage(&inner, &run_id, &model_request, &context_trace, None);
        let started = match tokio::select! {
            _ = cancellation.cancelled() => {
                emit_cancel(&inner, &request, &user_message);
                return;
            }
            changed = steer_updates.changed() => {
                if changed.is_err() {
                    emit_failure(
                        &inner,
                        &request,
                        &user_message,
                        agent_failure("steer_channel_closed", "Steer control channel closed", true),
                    );
                    return;
                }
                model_cancellation.cancel();
                repeated_errors = RepeatedErrors::default();
                if let Err(failure) =
                    commit_queued_steers(&inner, &request, &mut model_messages).await
                {
                    emit_failure(&inner, &request, &user_message, failure);
                    return;
                }
                if let Err(failure) = commit_loop_boundary(
                    &inner,
                    &run_id,
                    round.saturating_add(1),
                    &total_usage,
                    tool_call_count,
                    &last_response,
                    &supporting_event_ids,
                ) {
                    emit_failure(&inner, &request, &user_message, failure);
                    return;
                }
                continue 'model_rounds;
            }
            result = super::model_retry::start_model_with_retry(
                &inner, &request, round, &model_request, model_cancellation.clone(),
                &mut total_usage,
            ) => result,
        } {
            Ok(stream) => stream,
            Err(ModelStartFailure::ContextRejected(error)) => {
                if cancellation.is_cancelled() {
                    emit_cancel(&inner, &request, &user_message);
                    return;
                }
                match commit_context_recovery(
                    &inner,
                    &request,
                    round,
                    &model_request,
                    &context_trace,
                    context_recovery.as_ref(),
                    error,
                ) {
                    Ok(recovery) => {
                        context_recovery = Some(recovery);
                        continue 'model_rounds;
                    }
                    Err(error) => {
                        emit_failure(&inner, &request, &user_message, error);
                        return;
                    }
                }
            }
            Err(ModelStartFailure::Failure(error)) => {
                if cancellation.is_cancelled() {
                    emit_cancel(&inner, &request, &user_message);
                } else {
                    emit_failure(&inner, &request, &user_message, error);
                }
                return;
            }
        };

        let mut model_stream = started.stream;
        let model_timing = started.timing;
        let mut expected_sequence = started.expected_sequence;
        has_usage |= total_usage.input_tokens.is_some() || total_usage.output_tokens.is_some();
        // A required check is decided at Stop, after the last tool exchange.
        // Buffer its draft just like an outstanding noninteractive launch.
        let hold_output = reports
            .as_ref()
            .is_none_or(|e| e.unsettled() || e.needs_review());
        let mut response = String::new();
        let mut continuation = BTreeMap::new();
        let mut round_usage = started.usage;
        if let Some(input_tokens) = round_usage.as_ref().and_then(|usage| usage.input_tokens) {
            publish_context_usage(
                &inner,
                &run_id,
                &model_request,
                &context_trace,
                Some(input_tokens),
            );
        }
        let mut tool_calls = Vec::<PendingModelToolCall>::new();
        loop {
            let item = tokio::select! {
                _ = cancellation.cancelled() => {
                    emit_cancel(&inner, &request, &user_message);
                    return;
                }
                changed = steer_updates.changed() => {
                    if changed.is_err() {
                        emit_failure(
                            &inner,
                            &request,
                            &user_message,
                            agent_failure("steer_channel_closed", "Steer control channel closed", true),
                        );
                        return;
                    }
                    model_cancellation.cancel();
                    repeated_errors = RepeatedErrors::default();
                    if let Err(failure) =
                        commit_queued_steers(&inner, &request, &mut model_messages).await
                    {
                        emit_failure(&inner, &request, &user_message, failure);
                        return;
                    }
                    if let Err(failure) = commit_loop_boundary(
                        &inner,
                        &run_id,
                        round.saturating_add(1),
                        &total_usage,
                        tool_call_count,
                        &last_response,
                        &supporting_event_ids,
                    ) {
                        emit_failure(&inner, &request, &user_message, failure);
                        return;
                    }
                    continue 'model_rounds;
                }
                item = super::model_retry::next_model_event(&inner, &request, &mut model_stream, model_timing) => item,
            };
            // A Host stop may be accepted while polling the selected stream
            // item. Give that committed stop precedence over a late provider
            // error, EOF, or completion, as in the model-start failure path.
            if cancellation.is_cancelled() {
                emit_cancel(&inner, &request, &user_message);
                return;
            }
            let event = match item {
                Some(Ok(event)) => event,
                Some(Err(error)) => {
                    emit_failure(&inner, &request, &user_message, model_failure(error));
                    return;
                }
                None => {
                    emit_failure(
                        &inner,
                        &request,
                        &user_message,
                        agent_failure(
                            "model_stream_ended",
                            "model stream ended without Finish",
                            true,
                        ),
                    );
                    return;
                }
            };
            if let Err(error) = event.validate_for(&model_request.request_id, expected_sequence) {
                emit_failure(&inner, &request, &user_message, model_failure(error));
                return;
            }
            expected_sequence += 1;
            match event.payload {
                ModelEvent::ReasoningSummaryDelta { delta } => {
                    publish_telemetry(
                        &inner,
                        &run_id,
                        AgentTelemetryEnvelope {
                            telemetry_id: TelemetryId::new(format!(
                                "generic-{}-round-{round}-summary-{}",
                                run_id.as_str(),
                                event.sequence
                            )),
                            run_id: run_id.clone(),
                            provider_seq: Some(event.sequence),
                            payload: orchestral_core::agent_protocol::wire::ReasoningSummaryDelta {
                                summary_id: OutputId::new(format!(
                                    "generic-{}-round-{round}-summary",
                                    run_id.as_str()
                                )),
                                delta,
                            }
                            .into_telemetry(),
                        },
                    );
                }
                ModelEvent::TextDelta { delta } => {
                    response.push_str(&delta);
                    if hold_output {
                        continue;
                    }
                    publish_telemetry(
                        &inner,
                        &run_id,
                        AgentTelemetryEnvelope {
                            telemetry_id: TelemetryId::new(format!(
                                "generic-{}-round-{round}-delta-{}",
                                run_id.as_str(),
                                event.sequence
                            )),
                            run_id: run_id.clone(),
                            provider_seq: Some(event.sequence),
                            payload: AgentTelemetry::OutputDelta {
                                output_id: model_output_id(&run_id, round),
                                delta: Content::text(delta),
                            },
                        },
                    );
                }
                ModelEvent::Continuation { namespace, value } => {
                    if continuation.insert(namespace, value).is_some() {
                        emit_failure(
                            &inner,
                            &request,
                            &user_message,
                            model_event_failure("duplicate model continuation namespace"),
                        );
                        return;
                    }
                }
                ModelEvent::ToolCallStart {
                    call_id,
                    name,
                    extensions,
                } => {
                    if tool_calls.iter().any(|call| call.call_id == call_id) {
                        emit_failure(
                            &inner,
                            &request,
                            &user_message,
                            model_event_failure("duplicate model Tool call id"),
                        );
                        return;
                    }
                    tool_calls.push(PendingModelToolCall {
                        call_id,
                        name,
                        arguments: String::new(),
                        extensions,
                        ended: false,
                    });
                }
                ModelEvent::ToolCallArgumentsDelta { call_id, delta } => {
                    let Some(call) = tool_calls
                        .iter_mut()
                        .find(|call| call.call_id == call_id && !call.ended)
                    else {
                        emit_failure(
                            &inner,
                            &request,
                            &user_message,
                            model_event_failure("Tool arguments arrived before start or after end"),
                        );
                        return;
                    };
                    call.arguments.push_str(&delta);
                }
                ModelEvent::ToolCallEnd { call_id } => {
                    let Some(call) = tool_calls
                        .iter_mut()
                        .find(|call| call.call_id == call_id && !call.ended)
                    else {
                        emit_failure(
                            &inner,
                            &request,
                            &user_message,
                            model_event_failure("Tool call ended without one active start"),
                        );
                        return;
                    };
                    call.ended = true;
                }
                ModelEvent::Usage { usage: observed } => {
                    if observed.input_tokens.is_some() {
                        publish_context_usage(
                            &inner,
                            &run_id,
                            &model_request,
                            &context_trace,
                            observed.input_tokens,
                        );
                    }
                    round_usage = Some(observed);
                }
                ModelEvent::Finish { reason } => {
                    let committed_usage = round_usage.take();
                    let observation = GenericModelObservation {
                        finish_reason: reason.clone(),
                        response: response.clone(),
                        continuation: continuation.clone(),
                        usage: committed_usage.clone(),
                        tool_calls: tool_calls
                            .iter()
                            .map(|call| GenericObservedToolCall {
                                call_id: call.call_id.clone(),
                                name: call.name.clone(),
                                arguments: call.arguments.clone(),
                                extensions: call.extensions.clone(),
                                ended: call.ended,
                            })
                            .collect(),
                    };
                    let assistant_message = ModelMessage {
                        role: ModelRole::Assistant,
                        content: observation.assistant_content(),
                    };
                    let next_observed_prefix = context_trace.observed_prefix(
                        &run_id,
                        &model_request.request_id,
                        &observation,
                        dispatch_budget.max_output_tokens,
                    );
                    if let Err(failure) = commit_model_observation(
                        &inner,
                        &run_id,
                        round,
                        &model_request.request_id,
                        observation,
                    ) {
                        emit_failure(&inner, &request, &user_message, failure);
                        return;
                    }
                    if let Err(failure) = validate_observed_usage(
                        &inner.config,
                        &request,
                        &total_usage,
                        committed_usage.as_ref(),
                        dispatch_budget,
                    ) {
                        emit_failure(&inner, &request, &user_message, failure);
                        return;
                    }
                    if let Some(observed) = committed_usage.clone() {
                        merge_usage(&mut total_usage, observed);
                        has_usage = true;
                    }
                    observed_prefix = next_observed_prefix;
                    if let Some(recovery) = &mut context_recovery {
                        recovery.generation_observed();
                    }
                    let review_draft =
                        review_draft_step(model_step_limit, round, reserve_review_step);
                    if (review_draft || output_recovery.is_some_and(OutputRecovery::text_only))
                        && !tool_calls.is_empty()
                    {
                        emit_failure(&inner, &request, &user_message, agent_failure(
                            "unexpected_tool_call",
                            "The final answer attempted a Tool call despite having no tools available",
                            false,
                        ));
                        return;
                    }
                    match reason {
                        ModelFinishReason::Stop
                            if tool_calls.is_empty() && !response.is_empty() =>
                        {
                            // Bind the draft and the verification result in a single
                            // Session record before either can enter a later request.
                            let mut verification_issue = match &mut reports {
                                Some(evidence) => {
                                    evidence.exit_issue(&inner, &request, &cancellation).await
                                }
                                None => verification::issue(&inner, &request).await,
                            };
                            let mut completed_round = round;
                            let mut review_failure = None;
                            if let Some(evidence) = reports
                                .as_ref()
                                .filter(|e| verification_issue.is_none() && e.needs_review())
                            {
                                let issue = draft_review::issue(evidence);
                                let review = draft_review::Review {
                                    original: &model_request,
                                    reports: evidence,
                                    draft: &response,
                                    round,
                                    step_limit: model_step_limit,
                                    input_capacity: context_recovery
                                        .as_ref()
                                        .and_then(|r| r.input_capacity_tokens()),
                                };
                                let verdict = match review
                                    .run(
                                        &inner,
                                        &request,
                                        &mut total_usage,
                                        &cancellation,
                                        &mut steer_updates,
                                    )
                                    .await
                                {
                                    Ok(value) => value,
                                    Err(failure) => {
                                        emit_failure(&inner, &request, &user_message, failure);
                                        return;
                                    }
                                };
                                if cancellation.is_cancelled() {
                                    emit_cancel(&inner, &request, &user_message);
                                    return;
                                }
                                if verdict.is_some() {
                                    completed_round = rounds
                                        .next()
                                        .expect("review reserved the next model round");
                                    has_usage |= total_usage.input_tokens.is_some()
                                        || total_usage.output_tokens.is_some();
                                }
                                match verdict {
                                    Some(draft_review::Verdict::Allow) => {}
                                    Some(draft_review::Verdict::InvalidUsage(failure)) => {
                                        verification_issue =
                                            Some(format!("{} ({})", issue, failure.code));
                                        review_failure = Some(failure);
                                    }
                                    None if model_step_limit == Some(round) => {
                                        verification_issue =
                                            Some(draft_review::step_limit_issue(evidence));
                                    }
                                    Some(draft_review::Verdict::Withheld(cause)) => {
                                        verification_issue =
                                            Some(format!("{issue} {}", cause.description()));
                                    }
                                    None => {
                                        verification_issue =
                                            Some(format!("{issue} Draft review did not start."));
                                    }
                                }
                            }
                            let request_id = model_request.request_id.clone();
                            let payload = match &verification_issue {
                                Some(issue) => AgentSessionEvent::RunOutputUnverified {
                                    request_id,
                                    message: assistant_message.clone(),
                                    usage: committed_usage,
                                    issue: issue.clone(),
                                },
                                None => AgentSessionEvent::RunOutputCommitted {
                                    request_id,
                                    message: assistant_message.clone(),
                                    usage: committed_usage,
                                },
                            };
                            if let Err(failure) = append_session_event(
                                &inner,
                                AgentSessionEventDraft {
                                    event_id: AgentSessionEventId::new(format!(
                                        "generic-{}-output-{round}",
                                        run_id.as_str(),
                                    )),
                                    session_id: request.run.spec.session_id.clone(),
                                    run_id: run_id.clone(),
                                    payload,
                                },
                            )
                            .await
                            {
                                emit_failure(&inner, &request, &user_message, failure);
                                return;
                            }
                            // Preserve the usage failure even if another input is queued.
                            // A Run with unknown spend must never continue or deliver.
                            if let Some(failure) = review_failure {
                                emit_failure(&inner, &request, &user_message, failure);
                                return;
                            }
                            match try_emit_delivery(
                                &inner,
                                &request,
                                round,
                                DeliveryCandidate {
                                    response: response.clone(),
                                    verification_issue: verification_issue.clone(),
                                    advisory: reports
                                        .as_ref()
                                        .and_then(test_reports::CommandEvidence::issue),
                                },
                                has_usage.then_some(total_usage.clone()),
                                tool_call_count,
                                supporting_event_ids.clone(),
                            ) {
                                DeliveryCommit::Committed => {
                                    finish_session(&inner, &request);
                                    return;
                                }
                                DeliveryCommit::SteerPending => {
                                    // The text-only replacement has finished. The next
                                    // request now belongs to the queued user instruction.
                                    output_recovery = None;
                                    // Never promote a rejected draft to the previous
                                    // response when a queued Steer runs out of budget.
                                    last_response = if verification_issue.is_some() {
                                        String::new()
                                    } else {
                                        response
                                    };
                                    if let Some(limit) = continuation_limit(
                                        &inner.config,
                                        &request,
                                        &total_usage,
                                        completed_round,
                                        model_step_limit,
                                    ) {
                                        emit_limit_reached(
                                            &inner,
                                            &request,
                                            last_response,
                                            has_usage.then_some(total_usage),
                                            tool_call_count,
                                            started_event_id,
                                            limit,
                                        );
                                        return;
                                    }
                                    model_messages.push(match &verification_issue {
                                        Some(issue) => {
                                            crate::session_context::unverified_output(issue)
                                        }
                                        None => assistant_message,
                                    });
                                    if let Err(failure) =
                                        commit_queued_steers(&inner, &request, &mut model_messages)
                                            .await
                                    {
                                        emit_failure(&inner, &request, &user_message, failure);
                                        return;
                                    }
                                    if let Err(failure) = commit_loop_boundary(
                                        &inner,
                                        &run_id,
                                        completed_round.saturating_add(1),
                                        &total_usage,
                                        tool_call_count,
                                        &last_response,
                                        &supporting_event_ids,
                                    ) {
                                        emit_failure(&inner, &request, &user_message, failure);
                                        return;
                                    }
                                    continue 'model_rounds;
                                }
                                DeliveryCommit::InteractionPending => {
                                    emit_failure(
                                        &inner,
                                        &request,
                                        &user_message,
                                        agent_failure(
                                            "turn_not_settled",
                                            "model stopped while a Host input or approval request remained pending",
                                            true,
                                        ),
                                    );
                                    return;
                                }
                                DeliveryCommit::TerminationPending => {
                                    emit_cancel(&inner, &request, &user_message);
                                    return;
                                }
                                DeliveryCommit::CheckpointFailed => return,
                                DeliveryCommit::AlreadyTerminal => return,
                            }
                        }
                        // Charge the silent or partial attempt. Allow one
                        // recovery within the original Run limits.
                        ModelFinishReason::Length
                            if output_recovery.is_none()
                                && !review_draft
                                && tool_calls.is_empty()
                                && (tool_call_count > 0
                                    || model_messages
                                        .iter()
                                        .any(|message| message.role == ModelRole::Tool))
                                && committed_usage
                                    .as_ref()
                                    .is_some_and(|u| u.output_tokens.is_some_and(|n| n > 0))
                                && continuation_limit(
                                    &inner.config,
                                    &request,
                                    &total_usage,
                                    round,
                                    model_step_limit,
                                )
                                .is_none()
                                && batch_policy::first_truncation(&inner, &request, round) =>
                        {
                            if let Err(failure) = commit_loop_boundary(
                                &inner,
                                &run_id,
                                round.saturating_add(1),
                                &total_usage,
                                tool_call_count,
                                &last_response,
                                &supporting_event_ids,
                            ) {
                                emit_failure(&inner, &request, &user_message, failure);
                                return;
                            }
                            output_recovery =
                                Some(OutputRecovery::after(&response, tool_call_count));
                            continue 'model_rounds;
                        }
                        ModelFinishReason::Length
                            if tool_call_limit.is_none_or(|limit| tool_call_count < limit)
                                && continuation_limit(
                                    &inner.config,
                                    &request,
                                    &total_usage,
                                    round,
                                    model_step_limit,
                                )
                                .is_none()
                                && batch_policy::first_truncated_batch(
                                    &inner,
                                    &request,
                                    round,
                                    &tool_calls,
                                ) => {}
                        ModelFinishReason::Length => {
                            emit_incomplete(
                                &inner,
                                &request,
                                IncompleteRun {
                                    response,
                                    usage: has_usage.then_some(total_usage),
                                    tool_calls: tool_call_count,
                                    started_event_id,
                                    limit: RunLimitKind::OutputTokens,
                                    unresolved_issue: "model output limit reached",
                                },
                            );
                            return;
                        }
                        ModelFinishReason::Cancelled => {
                            emit_cancel(&inner, &request, &user_message);
                            return;
                        }
                        ModelFinishReason::ToolCalls | ModelFinishReason::Stop
                            if !tool_calls.is_empty() => {}
                        _ => {
                            emit_failure(
                                &inner,
                                &request,
                                &user_message,
                                agent_failure(
                                    "model_incomplete",
                                    format!(
                                        "model ended without a deliverable response: {reason:?}"
                                    ),
                                    false,
                                ),
                            );
                            return;
                        }
                    }

                    if let Some(limit) = continuation_limit(
                        &inner.config,
                        &request,
                        &total_usage,
                        round,
                        model_step_limit,
                    ) {
                        emit_limit_reached(
                            &inner,
                            &request,
                            response,
                            has_usage.then_some(total_usage),
                            tool_call_count,
                            started_event_id,
                            limit,
                        );
                        return;
                    }
                    let (assistant_message, batch) = if reason == ModelFinishReason::Length {
                        batch_policy::reject_truncated_batch(&tool_calls, tool_call_count)
                    } else {
                        if tool_calls.iter().any(|call| !call.ended) {
                            emit_failure(
                                &inner,
                                &request,
                                &user_message,
                                model_event_failure("model finished with an incomplete Tool call"),
                            );
                            return;
                        }
                        let mut assistant_content = assistant_message.content;
                        if !response.is_empty() {
                            last_response = response.clone();
                        }
                        let mut parsed_calls = Vec::with_capacity(tool_calls.len());
                        for call in tool_calls {
                            let arguments = match parse_tool_arguments(&call) {
                                Ok(arguments) => arguments,
                                Err(failure) => {
                                    emit_failure(&inner, &request, &user_message, failure);
                                    return;
                                }
                            };
                            assistant_content.push(ModelContent::ToolCall {
                                call_id: call.call_id.clone(),
                                name: call.name.clone(),
                                arguments: arguments.clone(),
                                extensions: call.extensions.clone(),
                            });
                            parsed_calls.push((call, arguments));
                        }
                        let assistant_message = ModelMessage {
                            role: ModelRole::Assistant,
                            content: assistant_content,
                        };

                        // Check the whole batch before the first effect. A later
                        // invalid name or exhausted budget must not hide a write.
                        let minimum = parsed_calls
                            .iter()
                            .filter(|(call, _)| consumes_tool_call(&call.name))
                            .count() as u64;
                        if let Err(limit) =
                            reserve_tool_calls(tool_call_count, minimum, tool_call_limit)
                        {
                            emit_limit_reached(
                                &inner,
                                &request,
                                last_response,
                                has_usage.then_some(total_usage),
                                tool_call_count,
                                started_event_id,
                                limit,
                            );
                            return;
                        }
                        let preflight = preflight_calls(
                            &inner,
                            &unresolved,
                            &run_id,
                            &parsed_calls,
                            run_skills.is_some(),
                        )
                        .await;
                        let skipped = if preflight.is_ok() {
                            repeated_errors
                                .repeated_reads(&inner, &run_id, &parsed_calls)
                                .await
                        } else {
                            None
                        };
                        let stop = match &skipped {
                            Some(ids) => ids.len() == parsed_calls.len(),
                            None => repeated_errors.would_repeat(&assistant_message),
                        };
                        if stop {
                            emit_failure(&inner, &request, &user_message, agent_failure(
                                "tool_no_progress",
                                "Repeated identical non-retryable Tool errors. Inspect the last result and change the approach before continuing.",
                                false,
                            ));
                            return;
                        }
                        let batch = match preflight {
                            Err(failure)
                                if matches!(
                                    failure.code.as_str(),
                                    "run_restricted" | "input_schema_violation"
                                ) =>
                            {
                                batch_policy::rejected_batch(
                                    &parsed_calls,
                                    &failure,
                                    tool_call_count,
                                )
                            }
                            Err(failure)
                                if failure.code == "tool_not_found" && !corrected_unknown_tool =>
                            {
                                corrected_unknown_tool = true;
                                batch_policy::rejected_batch(
                                    &parsed_calls,
                                    &failure,
                                    tool_call_count,
                                )
                            }
                            Err(failure) => {
                                emit_failure(&inner, &request, &user_message, failure);
                                return;
                            }
                            Ok(needs_observations) => {
                                let yield_requested = CancellationToken::new();
                                let batch = execute_tool_batch(ToolBatchRequest {
                                    skipped: skipped.unwrap_or_default(),
                                    reports: reports.as_mut(),
                                    inner: inner.clone(),
                                    request: request.clone(),
                                    user_message: user_message.clone(),
                                    run_skills: run_skills.clone(),
                                    round,
                                    model_request_id: model_request.request_id.clone(),
                                    observations: needs_observations.then(|| {
                                        crate::tool_runtime::ModelToolObservations::from_messages(
                                            &model_request.messages,
                                        )
                                    }),
                                    parsed_calls,
                                    cancellation: cancellation.clone(),
                                    yield_requested: yield_requested.clone(),
                                    tool_call_count,
                                    tool_call_limit,
                                    last_response: last_response.clone(),
                                    total_usage: total_usage.clone(),
                                    has_usage,
                                    started_event_id: started_event_id.clone(),
                                });
                                tokio::pin!(batch);
                                tokio::select! {
                                    result = &mut batch => result,
                                    _ = steer_updates.changed() => {
                                        // Keep the dispatched future alive so its effects
                                        // are observed and journaled. Cooperative waits
                                        // return promptly without cancelling the process.
                                        yield_requested.cancel();
                                        batch.await
                                    }
                                }
                            }
                        };
                        (assistant_message, batch)
                    };
                    let ToolBatchExecution::Completed {
                        tool_results,
                        retained_artifacts,
                        tool_call_count: observed_tool_call_count,
                        supporting_event_ids: workflow_event_ids,
                        failure: batch_failure,
                    } = batch
                    else {
                        return;
                    };
                    output_recovery = None;
                    tool_call_count = observed_tool_call_count;
                    supporting_event_ids.extend(workflow_event_ids);
                    repeated_errors.observe(&assistant_message, &tool_results);
                    let tool_message = ModelMessage {
                        role: ModelRole::Tool,
                        content: tool_results,
                    };
                    if let Err(failure) = append_session_event(
                        &inner,
                        AgentSessionEventDraft {
                            event_id: AgentSessionEventId::new(format!(
                                "generic-{}-tool-exchange-{round}",
                                run_id.as_str()
                            )),
                            session_id: request.run.spec.session_id.clone(),
                            run_id: run_id.clone(),
                            payload: AgentSessionEvent::ToolExchangeCommitted {
                                request_id: model_request.request_id.clone(),
                                assistant: assistant_message.clone(),
                                tool: tool_message.clone(),
                                retained_artifacts,
                                usage: committed_usage,
                            },
                        },
                    )
                    .await
                    {
                        emit_failure(&inner, &request, &user_message, failure);
                        return;
                    }
                    if cancellation.is_cancelled() {
                        emit_cancel(&inner, &request, &user_message);
                        return;
                    }
                    if let Some(failure) = batch_failure {
                        emit_failure(&inner, &request, &user_message, failure);
                        return;
                    }
                    if let Err(failure) = commit_loop_boundary(
                        &inner,
                        &run_id,
                        round.saturating_add(1),
                        &total_usage,
                        tool_call_count,
                        &last_response,
                        &supporting_event_ids,
                    ) {
                        emit_failure(&inner, &request, &user_message, failure);
                        return;
                    }
                    continue 'model_rounds;
                }
                _ => {
                    emit_failure(
                        &inner,
                        &request,
                        &user_message,
                        agent_failure(
                            "unknown_model_event",
                            "model backend emitted an unsupported event",
                            false,
                        ),
                    );
                    return;
                }
            }
        }
    }

    emit_failure(
        &inner,
        &request,
        &user_message,
        agent_failure(
            "model_step_counter_exhausted",
            "model step counter exhausted before the turn settled",
            false,
        ),
    );
}
