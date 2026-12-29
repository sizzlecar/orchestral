use super::process_status::ProcessStatus;
use super::*;
use crate::tools::{CommandLaunch, EXEC_COMMAND_ID, WRITE_STDIN_ID};

pub(super) struct ToolBatchRequest<'a> {
    pub(super) skipped: BTreeSet<ToolCallId>,
    pub(super) reports: Option<&'a mut test_reports::CommandEvidence>,
    pub(super) inner: Arc<GenericInner>,
    pub(super) request: AgentStartRequest,
    pub(super) user_message: ModelMessage,
    pub(super) run_skills: Option<Arc<SkillRuntime>>,
    pub(super) round: u64,
    pub(super) model_request_id: ModelRequestId,
    pub(super) observations: Option<crate::tool_runtime::ModelToolObservations>,
    pub(super) parsed_calls: Vec<(PendingModelToolCall, serde_json::Value)>,
    pub(super) cancellation: CancellationToken,
    pub(super) yield_requested: CancellationToken,
    pub(super) tool_call_count: u64,
    pub(super) tool_call_limit: Option<u64>,
    pub(super) last_response: String,
    pub(super) total_usage: ModelUsage,
    pub(super) has_usage: bool,
    pub(super) started_event_id: AgentEventId,
}

pub(super) enum ToolBatchExecution {
    Completed {
        tool_results: Vec<ModelContent>,
        retained_artifacts: Vec<ArtifactRefWithDigest>,
        tool_call_count: u64,
        supporting_event_ids: Vec<AgentEventId>,
        failure: Option<AgentFailure>,
    },
    Terminal,
}

// Keep control, approval, write, and over-budget batches on the unchanged
// serial path. Never start a prefix while deciding whether the rest qualifies.
async fn dispatch_independent_reads(
    request: &ToolBatchRequest<'_>,
) -> Option<Vec<GuardedToolResult>> {
    const MAX_READS: usize = 4;
    let calls = &request.parsed_calls;
    if !(2..=MAX_READS).contains(&calls.len()) {
        return None;
    }
    let tools = request.inner.tools.as_ref()?;
    let run_id = &request.request.run.spec.run_id;
    reserve_tool_calls(
        request.tool_call_count,
        calls.len() as u64,
        request.tool_call_limit,
    )
    .ok()?;
    // One sandbox process may accompany passive readers. Two processes
    // share the Run's temporary directory and retain per-Run ordering.
    if calls.iter().any(|(c, _)| {
        matches!(
            c.name.as_str(),
            REQUEST_INPUT_TOOL_NAME | SKILL_READ_TOOL_NAME | WORKFLOW_TOOL_NAME
        )
    }) || calls
        .iter()
        .filter(|(c, _)| !tools.runtime.observation_only(&c.name))
        .count()
        > 1
    {
        return None;
    }
    let mut plans = Vec::with_capacity(calls.len());
    let mut evidence = Vec::with_capacity(calls.len());
    for (call, arguments) in calls {
        let invocation = ToolInvocation {
            run_id: run_id.clone(),
            call_id: ToolCallId::new(call.call_id.as_str()),
            tool_id: tools.runtime.resolve_tool_id(&call.name).ok()??,
            arguments: arguments.clone(),
        };
        plans.push(
            tools
                .runtime
                .prepare_parallel_read(
                    invocation.clone(),
                    &tools.run_grant,
                    request.cancellation.clone(),
                    request.yield_requested.clone(),
                )
                .await?,
        );
        evidence.push(
            tools
                .runtime
                .activity_evidence(&invocation, None)
                .unwrap_or_default(),
        );
    }
    if request.cancellation.is_cancelled()
        || request.yield_requested.is_cancelled()
        || immediate_steer_pending(&request.inner, run_id)
    {
        return None;
    }
    for ((call, _), evidence) in calls.iter().zip(evidence) {
        publish_tool_activity(
            &request.inner,
            run_id,
            request.round,
            &call.call_id,
            &call.name,
            ToolActivityState::Running,
            &evidence,
        );
    }
    // Poll in this task, never detach siblings. Drain all outcomes in model
    // order even on cancellation or an unknown effect.
    Some(futures_util::future::join_all(plans).await)
}

pub(super) async fn execute_tool_batch(request: ToolBatchRequest<'_>) -> ToolBatchExecution {
    let mut completed_reads = if request.observations.is_none() && request.skipped.is_empty() {
        dispatch_independent_reads(&request)
            .await
            .map(Vec::into_iter)
    } else {
        None
    };
    let ToolBatchRequest {
        skipped,
        mut reports,
        inner,
        request,
        user_message,
        run_skills,
        round,
        model_request_id,
        observations,
        parsed_calls,
        cancellation,
        yield_requested,
        mut tool_call_count,
        tool_call_limit,
        last_response,
        total_usage,
        has_usage,
        started_event_id,
    } = request;
    let run_id = request.run.spec.run_id.clone();
    let pending_calls = parsed_calls
        .iter()
        .map(|(call, _)| ToolCallId::new(call.call_id.as_str()))
        .collect::<Vec<_>>();
    let observations =
        if let (Some(tools), Some(observations)) = (inner.tools.as_ref(), observations) {
            match tools
                .runtime
                .freeze_model_observations(&run_id, &observations, &pending_calls)
                .await
            {
                Ok(observations) => observations,
                Err(error) => {
                    emit_failure(
                        &inner,
                        &request,
                        &user_message,
                        agent_failure(
                            "tool_observation_unavailable",
                            format!("Tool read evidence could not be verified: {error:?}"),
                            false,
                        ),
                    );
                    return ToolBatchExecution::Terminal;
                }
            }
        } else {
            crate::tool_runtime::FrozenToolObservations::default()
        };
    let mut supporting_event_ids = Vec::new();
    let mut tool_results = Vec::with_capacity(parsed_calls.len());
    let mut retained_artifacts = BTreeMap::<String, ArtifactRefWithDigest>::new();
    let mut failure = None;
    let mut waiting = BTreeSet::new();
    let mut stopped_by = "interruption";
    for (call, arguments) in parsed_calls {
        let internal_activity_evidence = internal_tool_activity_evidence(&call.name, &arguments);
        if completed_reads.is_none() && cancellation.is_cancelled() {
            if tool_results.is_empty() {
                emit_cancel(&inner, &request, &user_message);
                return ToolBatchExecution::Terminal;
            }
            break;
        }
        // Immediate Steer is a dispatch barrier. Deferred queue entries
        // deliberately leave the current batch alone.
        if completed_reads.is_none()
            && (yield_requested.is_cancelled() || immediate_steer_pending(&inner, &run_id))
        {
            break;
        }
        if skipped.contains(&ToolCallId::new(call.call_id.as_str())) {
            tool_results.push(undispatched_call(call.call_id));
            continue;
        }
        // A pending exit protects later mutations, not unrelated observations.
        // Resolve the descriptor before reserving credit and keep the ordinary
        // guarded path (including approvals) for every eligible call. Never
        // reorder a read across a skipped write.
        let passive_id = if waiting.is_empty() {
            None
        } else {
            stopped_by = "waiting for process exit";
            let Some(tools) = &inner.tools else { break };
            let Ok(Some(id)) = tools.runtime.resolve_tool_id(&call.name) else {
                break;
            };
            let poll = id.as_str() == WRITE_STDIN_ID
                && call.name == "write_stdin"
                && verification::is_stdin_poll(&arguments);
            if !poll && !tools.runtime.observation_only(&call.name) {
                break;
            }
            Some(id)
        };
        if call.name == REQUEST_INPUT_TOOL_NAME {
            if !inner.config.input_requests_enabled {
                emit_failure(
                    &inner,
                    &request,
                    &user_message,
                    agent_failure(
                        "input_requests_disabled",
                        "the Host does not accept model-requested input in this Agent",
                        false,
                    ),
                );
                return ToolBatchExecution::Terminal;
            }
            let prompt = match parse_input_request(arguments) {
                Ok(prompt) => prompt,
                Err(failure) => {
                    emit_failure(&inner, &request, &user_message, failure);
                    return ToolBatchExecution::Terminal;
                }
            };
            let result = match await_agent_input(
                inner.clone(),
                &run_id,
                round,
                &call.call_id,
                prompt,
                cancellation.clone(),
            )
            .await
            {
                InputWaitOutcome::Resolved(result) => result,
                InputWaitOutcome::Cancelled if !tool_results.is_empty() => break,
                InputWaitOutcome::Cancelled => {
                    emit_cancel(&inner, &request, &user_message);
                    return ToolBatchExecution::Terminal;
                }
                InputWaitOutcome::Failed(failure) => {
                    emit_failure(&inner, &request, &user_message, failure);
                    return ToolBatchExecution::Terminal;
                }
            };
            tool_results.push(ModelContent::ToolResult {
                call_id: call.call_id,
                result,
                is_error: false,
            });
            continue;
        }
        if call.name == SKILL_READ_TOOL_NAME {
            let Some(skills) = run_skills.as_ref() else {
                emit_failure(
                    &inner,
                    &request,
                    &user_message,
                    agent_failure(
                        "skill_catalog_unavailable",
                        "model requested a Skill read without a bound Skill catalog",
                        false,
                    ),
                );
                return ToolBatchExecution::Terminal;
            };
            publish_tool_activity(
                &inner,
                &run_id,
                round,
                &call.call_id,
                &call.name,
                ToolActivityState::Running,
                &internal_activity_evidence,
            );
            let observation =
                match execute_skill_read(&inner, &request, skills, round, &call.call_id, arguments)
                    .await
                {
                    Ok(observation) => observation,
                    Err(failure) => {
                        emit_failure(&inner, &request, &user_message, failure);
                        return ToolBatchExecution::Terminal;
                    }
                };
            publish_tool_activity(
                &inner,
                &run_id,
                round,
                &call.call_id,
                &call.name,
                if observation.is_error {
                    ToolActivityState::Failed
                } else {
                    ToolActivityState::Succeeded
                },
                &internal_activity_evidence,
            );
            tool_results.push(ModelContent::ToolResult {
                call_id: call.call_id,
                result: observation.result,
                is_error: observation.is_error,
            });
            continue;
        }
        let Some(tools) = inner.tools.as_ref() else {
            emit_failure(
                &inner,
                &request,
                &user_message,
                agent_failure(
                    "tool_runtime_unavailable",
                    "model requested an effect Tool but this Agent has no Host Tool runtime",
                    false,
                ),
            );
            return ToolBatchExecution::Terminal;
        };
        tool_call_count = match reserve_tool_call(tool_call_count, tool_call_limit) {
            Ok(next) => next,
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
                return ToolBatchExecution::Terminal;
            }
        };
        if call.name == WORKFLOW_TOOL_NAME {
            let remaining_tool_calls =
                tool_call_limit.map(|limit| limit.saturating_sub(tool_call_count));
            if remaining_tool_calls == Some(0) {
                emit_incomplete(
                    &inner,
                    &request,
                    IncompleteRun {
                        response: last_response,
                        usage: has_usage.then_some(total_usage),
                        tool_calls: tool_call_count,
                        started_event_id,
                        limit: RunLimitKind::ToolCalls,
                        unresolved_issue: "Workflow has no remaining Tool call budget",
                    },
                );
                return ToolBatchExecution::Terminal;
            }
            if let Err(failure) = commit_workflow_attempt_started(
                &inner,
                &run_id,
                round,
                &model_request_id,
                &call.call_id,
                &call.arguments,
            ) {
                emit_failure(&inner, &request, &user_message, failure);
                return ToolBatchExecution::Terminal;
            }
            publish_tool_activity(
                &inner,
                &run_id,
                round,
                &call.call_id,
                &call.name,
                ToolActivityState::Running,
                &internal_activity_evidence,
            );
            let observation = match execute_workflow_call(
                inner.clone(),
                tools,
                WorkflowCallRequest {
                    run_id: &run_id,
                    call_id: &call.call_id,
                    arguments,
                    remaining_tool_calls,
                    cancellation: cancellation.clone(),
                    recovery_replay: false,
                },
            )
            .await
            {
                WorkflowCallExecution::Observed(observation) => observation,
                WorkflowCallExecution::Cancelled if !tool_results.is_empty() => break,
                WorkflowCallExecution::Cancelled => {
                    emit_cancel(&inner, &request, &user_message);
                    return ToolBatchExecution::Terminal;
                }
                WorkflowCallExecution::UnknownEffect(message) => {
                    if let Err(failure) = append_effect_uncertainty(
                        &inner,
                        &request,
                        round,
                        &call.call_id,
                        WORKFLOW_TOOL_NAME,
                        &message,
                    )
                    .await
                    {
                        emit_failure(&inner, &request, &user_message, failure);
                        return ToolBatchExecution::Terminal;
                    }
                    emit_failure(
                        &inner,
                        &request,
                        &user_message,
                        agent_failure("tool_unknown_effect", message, false),
                    );
                    return ToolBatchExecution::Terminal;
                }
                WorkflowCallExecution::RecoveryFailed(failure) => {
                    emit_failure(&inner, &request, &user_message, failure);
                    return ToolBatchExecution::Terminal;
                }
            };
            tool_call_count = match reserve_tool_calls(
                tool_call_count,
                observation.tool_calls,
                tool_call_limit,
            ) {
                Ok(next) => next,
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
                    return ToolBatchExecution::Terminal;
                }
            };
            publish_tool_activity(
                &inner,
                &run_id,
                round,
                &call.call_id,
                &call.name,
                if observation.is_error {
                    ToolActivityState::Failed
                } else {
                    ToolActivityState::Succeeded
                },
                &internal_activity_evidence,
            );
            let Some(workflow_event_id) = publish_workflow_output(
                &inner,
                &run_id,
                round,
                &call.call_id,
                observation.result.clone(),
            ) else {
                return ToolBatchExecution::Terminal;
            };
            supporting_event_ids.push(workflow_event_id);
            tool_results.push(ModelContent::ToolResult {
                call_id: call.call_id,
                result: observation.result,
                is_error: observation.is_error,
            });
            continue;
        }
        let resolved = match passive_id {
            Some(id) => Ok(Some(id)),
            None => tools.runtime.resolve_tool_id(&call.name),
        };
        let tool_id = match resolved {
            Ok(Some(tool_id)) => tool_id,
            Ok(None) => {
                emit_failure(
                    &inner,
                    &request,
                    &user_message,
                    agent_failure(
                        "tool_not_found",
                        format!("model requested an unknown Tool: {}", call.name),
                        false,
                    ),
                );
                return ToolBatchExecution::Terminal;
            }
            Err(error) => {
                emit_failure(
                    &inner,
                    &request,
                    &user_message,
                    agent_failure("tool_runtime_unavailable", error.to_string(), true),
                );
                return ToolBatchExecution::Terminal;
            }
        };
        let invocation = ToolInvocation {
            run_id: run_id.clone(),
            call_id: ToolCallId::new(call.call_id.as_str()),
            tool_id,
            arguments,
        };
        let activity_evidence = tools
            .runtime
            .activity_evidence(&invocation, None)
            .unwrap_or_default();
        let mut denied = false;
        let result = if let Some(reads) = &mut completed_reads {
            reads.next().expect("one joined result per planned read")
        } else {
            publish_tool_activity(
                &inner,
                &run_id,
                round,
                &call.call_id,
                &call.name,
                ToolActivityState::Running,
                &activity_evidence,
            );
            tools
                .runtime
                .invoke_with_observations(
                    invocation.clone(),
                    tools.run_grant.clone(),
                    None,
                    cancellation.clone(),
                    yield_requested.clone(),
                    &observations,
                )
                .await
        };
        let result = match result {
            GuardedToolResult::ApprovalRequired { binding, summary } => {
                match await_tool_approval(
                    inner.clone(),
                    tools,
                    ToolApprovalWaitRequest {
                        run_id: &run_id,
                        round,
                        model_call_id: &call.call_id,
                        binding,
                        summary,
                        cancellation: cancellation.clone(),
                    },
                )
                .await
                {
                    ApprovalWaitOutcome::Allowed(_)
                        if yield_requested.is_cancelled()
                            || immediate_steer_pending(&inner, &run_id) =>
                    {
                        break
                    }
                    ApprovalWaitOutcome::Allowed(capability) => {
                        tools
                            .runtime
                            .invoke_with_observations(
                                invocation.clone(),
                                tools.run_grant.clone(),
                                Some(*capability),
                                cancellation.clone(),
                                yield_requested.clone(),
                                &observations,
                            )
                            .await
                    }
                    ApprovalWaitOutcome::Denied => {
                        denied = true;
                        GuardedToolResult::Outcome {
                            outcome: denied_outcome(),
                            cached: false,
                        }
                    }
                    ApprovalWaitOutcome::Cancelled if !tool_results.is_empty() => break,
                    ApprovalWaitOutcome::Cancelled => {
                        emit_cancel(&inner, &request, &user_message);
                        return ToolBatchExecution::Terminal;
                    }
                    ApprovalWaitOutcome::Failed(failure) => {
                        emit_failure(&inner, &request, &user_message, failure);
                        return ToolBatchExecution::Terminal;
                    }
                }
            }
            result => result,
        };
        let terminal_activity_evidence = match &result {
            GuardedToolResult::Outcome { outcome, .. } => {
                let base = tools
                    .runtime
                    .activity_evidence(&invocation, Some(outcome))
                    .unwrap_or_else(|_| activity_evidence.clone());
                tool_terminal_activity_evidence(&base, outcome)
            }
            GuardedToolResult::ApprovalRequired { .. } => activity_evidence.clone(),
        };
        match result {
            GuardedToolResult::ApprovalRequired { binding, .. } => {
                publish_tool_activity(
                    &inner,
                    &run_id,
                    round,
                    &call.call_id,
                    &call.name,
                    ToolActivityState::Failed,
                    &terminal_activity_evidence,
                );
                emit_failure(
                    &inner,
                    &request,
                    &user_message,
                    AgentFailure {
                        code: "approval_capability_rejected".to_owned(),
                        message:
                            "Tool still requires approval after the Host resolved the exact request"
                                .to_owned(),
                        retryable: false,
                        details: serde_json::to_value(binding).unwrap_or(serde_json::Value::Null),
                    },
                );
                return ToolBatchExecution::Terminal;
            }
            GuardedToolResult::Outcome {
                outcome: ToolOutcome::UnknownEffect { message },
                ..
            } => {
                publish_tool_activity(
                    &inner,
                    &run_id,
                    round,
                    &call.call_id,
                    &call.name,
                    if cancellation.is_cancelled() {
                        ToolActivityState::Cancelled
                    } else {
                        ToolActivityState::Failed
                    },
                    &terminal_activity_evidence,
                );
                if let Err(error) = append_effect_uncertainty(
                    &inner,
                    &request,
                    round,
                    &call.call_id,
                    &call.name,
                    &message,
                )
                .await
                {
                    emit_failure(&inner, &request, &user_message, error);
                    return ToolBatchExecution::Terminal;
                }
                let error = agent_failure("tool_unknown_effect", message.clone(), false);
                if pending_calls.len() == 1 {
                    if cancellation.is_cancelled() {
                        emit_cancel(&inner, &request, &user_message);
                    } else {
                        emit_failure(&inner, &request, &user_message, error);
                    }
                    return ToolBatchExecution::Terminal;
                }
                failure = Some(error);
                tool_results.push(ModelContent::ToolResult {
                    call_id: call.call_id,
                    result: serde_json::json!({"status":"unknown_effect", "message":message}),
                    is_error: true,
                });
                if completed_reads.is_some() {
                    continue;
                }
                break;
            }
            GuardedToolResult::Outcome {
                outcome: ToolOutcome::Cancelled,
                ..
            } if cancellation.is_cancelled() => {
                publish_tool_activity(
                    &inner,
                    &run_id,
                    round,
                    &call.call_id,
                    &call.name,
                    ToolActivityState::Cancelled,
                    &terminal_activity_evidence,
                );
                tool_results.push(ModelContent::ToolResult {
                    call_id: call.call_id,
                    result: serde_json::json!({"status":"cancelled"}),
                    is_error: true,
                });
                if completed_reads.is_some() {
                    continue;
                }
                break;
            }
            GuardedToolResult::Outcome { outcome, .. } => {
                let serial_suffix =
                    completed_reads.is_none() && tool_results.len() + 1 < pending_calls.len();
                let proceed = tokio::select! {
                    biased;
                    proceed = observe_outcome(
                        reports.as_deref_mut(), tools.runtime.as_ref(),
                        &invocation, &outcome, serial_suffix, &mut waiting,
                    ) => proceed,
                    _ = cancellation.cancelled() => false,
                    _ = yield_requested.cancelled() => false,
                };
                for artifact in retained_artifacts_for_outcome(&outcome) {
                    retained_artifacts.insert(artifact.artifact_ref.as_str().to_owned(), artifact);
                }
                let (result, is_error) =
                    match model_tool_result(tools.runtime.as_ref(), &invocation, outcome) {
                        Ok(result) => result,
                        Err(error) => {
                            emit_failure(
                                &inner,
                                &request,
                                &user_message,
                                agent_failure(
                                    "tool_result_projection_failed",
                                    error.to_string(),
                                    false,
                                ),
                            );
                            return ToolBatchExecution::Terminal;
                        }
                    };
                publish_tool_activity(
                    &inner,
                    &run_id,
                    round,
                    &call.call_id,
                    &call.name,
                    if is_error {
                        ToolActivityState::Failed
                    } else {
                        ToolActivityState::Succeeded
                    },
                    &terminal_activity_evidence,
                );
                tool_results.push(ModelContent::ToolResult {
                    call_id: call.call_id,
                    result,
                    is_error,
                });
                if serial_suffix && !proceed {
                    stopped_by = "waiting for foreground exit";
                    break;
                }
            }
        }
        if denied {
            stopped_by = "approval denied";
            // The suffix passed preflight before the denial took effect.
            break;
        }
    }
    // Skip receipts are also reconstructed from absent effects during recovery.
    // Keep them canonical and report the live dispatch reason separately.
    if tool_results.len() < pending_calls.len() {
        let reason = if cancellation.is_cancelled() {
            "run cancelled"
        } else if yield_requested.is_cancelled() || immediate_steer_pending(&inner, &run_id) {
            "user guidance received"
        } else if failure.is_some() {
            "unresolved tool effect"
        } else {
            stopped_by
        };
        let skipped = pending_calls.len() - tool_results.len();
        publish_telemetry(
            &inner,
            &run_id,
            AgentTelemetryEnvelope {
                telemetry_id: TelemetryId::new(format!(
                    "generic-{}-skipped-{round}",
                    run_id.as_str()
                )),
                run_id: run_id.clone(),
                provider_seq: None,
                payload: AgentTelemetry::ProgressReported {
                    message: format!("Skipped {skipped} tool call(s) before dispatch ({reason})"),
                    fraction: None,
                },
            },
        );
    }
    // Preserve atomic call/result pairs, including the unexecuted suffix.
    for pending in pending_calls.iter().skip(tool_results.len()) {
        tool_results.push(undispatched_call(ModelToolCallId::new(pending.as_str())));
    }
    ToolBatchExecution::Completed {
        failure,
        tool_results,
        retained_artifacts: retained_artifacts.into_values().collect(),
        tool_call_count,
        supporting_event_ids,
    }
}

// Observe each guarded result once. A foreground wait may end before the
// process exits. Serial siblings must not see partial work in that case.
// Host-approved parallel inspections have already dispatched and must drain.
async fn observe_outcome(
    reports: Option<&mut test_reports::CommandEvidence>,
    runtime: &dyn AgentToolRuntime,
    invocation: &ToolInvocation,
    outcome: &ToolOutcome,
    serial_suffix: bool,
    waiting: &mut BTreeSet<u64>,
) -> bool {
    let foreground = serial_suffix
        && invocation.tool_id.as_str() == EXEC_COMMAND_ID
        && CommandLaunch::parse(&invocation.arguments)
            .is_ok_and(|launch| launch.implicit_foreground(&invocation.arguments));
    let args = &invocation.arguments;
    let poll = serial_suffix
        && args.get("action").is_none()
        && invocation.tool_id.as_str() == WRITE_STDIN_ID
        && verification::is_stdin_poll(args);
    let status = match (reports, outcome) {
        (Some(reports), _) => reports.observe(runtime, invocation, outcome).await,
        // With explicit verification, effects normally wait until delivery
        // for inspection. Only look up a process that gates more dispatch.
        (None, ToolOutcome::Completed { output }) if foreground || poll => tokio::time::timeout(
            test_reports::IO_BUDGET,
            ProcessStatus::inspect(runtime, output),
        )
        .await
        .ok()
        .flatten(),
        _ => None,
    };
    if serial_suffix
        && invocation.tool_id.as_str() == WRITE_STDIN_ID
        && args.get("action").is_some()
    {
        let ToolOutcome::Completed { output } = outcome else {
            return true;
        };
        let Some(batch) = super::process_status::ProcessBatch::inspect(runtime, args, output).await
        else {
            return false;
        };
        for id in batch.finished.keys() {
            waiting.remove(id);
        }
        if args["action"] == "wait_all"
            || (args["action"] == "wait_any" && batch.finished.is_empty())
        {
            waiting.extend(batch.pending);
        }
    }
    if poll {
        let Some(session) = args["session_id"].as_u64() else {
            return false;
        };
        record_poll(waiting, session, args, status);
    }
    !foreground
        || !matches!(outcome, ToolOutcome::Completed { .. })
        || matches!(status, Some(ProcessStatus::Exited(_)))
}

fn record_poll(
    waiting: &mut BTreeSet<u64>,
    session: u64,
    args: &serde_json::Value,
    status: Option<ProcessStatus>,
) {
    if matches!(status, Some(ProcessStatus::Exited(_))) {
        waiting.remove(&session);
        return;
    }
    // Missing or mismatched metadata cannot confirm an exit. An explicit
    // output sample never starts a wait, even if its artifact is unavailable.
    let output_wait = matches!(status,
        Some(ProcessStatus::Running { id, output_wait: true }) if id == session);
    if verification::completion_poll(args, output_wait) {
        waiting.insert(session);
    }
}

#[cfg(test)]
mod poll_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unavailable_output_samples_neither_start_nor_clear_a_wait() {
        let mut waits = BTreeSet::new();
        let sample = json!({"session_id":7, "wait_mode":"output"});
        record_poll(&mut waits, 7, &sample, None);
        assert!(waits.is_empty());
        let poll = json!({"session_id":7});
        record_poll(
            &mut waits,
            7,
            &poll,
            Some(ProcessStatus::Running {
                id: 7,
                output_wait: true,
            }),
        );
        assert!(waits.is_empty());
        record_poll(&mut waits, 7, &poll, None);
        record_poll(&mut waits, 7, &sample, None);
        assert_eq!(waits, BTreeSet::from([7]));
        record_poll(&mut waits, 7, &sample, Some(ProcessStatus::Exited(1)));
        assert!(waits.is_empty());
    }
}

fn immediate_steer_pending(inner: &GenericInner, run_id: &RunId) -> bool {
    inner
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .runs
        .get(run_id)
        .is_some_and(|run| run.queued_steers.iter().any(|item| !item.deferred))
}

/// Internal control Tools are owned by the Generic Agent rather than the
/// guarded Tool registry, so their small semantic projection stays here.
fn internal_tool_activity_evidence(
    tool_name: &str,
    arguments: &serde_json::Value,
) -> Vec<ToolActivityEvidence> {
    match tool_name {
        SKILL_READ_TOOL_NAME => note_argument(arguments, "name"),
        WORKFLOW_TOOL_NAME => note_argument(arguments, "workflow_id"),
        _ => Vec::new(),
    }
}

fn note_argument(arguments: &serde_json::Value, name: &str) -> Vec<ToolActivityEvidence> {
    arguments
        .get(name)
        .and_then(serde_json::Value::as_str)
        .and_then(bounded_activity_detail)
        .map(|text| ToolActivityEvidence::Note { text })
        .into_iter()
        .collect()
}

fn tool_terminal_activity_evidence(
    base: &[ToolActivityEvidence],
    outcome: &ToolOutcome,
) -> Vec<ToolActivityEvidence> {
    let (code, message) = match outcome {
        ToolOutcome::Rejected { code, message } | ToolOutcome::Failed { code, message, .. } => {
            (code.as_str(), message.as_str())
        }
        ToolOutcome::UnknownEffect { message } => ("unknown_effect", message.as_str()),
        _ => return base.to_vec(),
    };
    let Some(code) = bounded_activity_detail(code) else {
        return base.to_vec();
    };
    let (message, details) = activity_error_presentation(message);
    let mut evidence = base.iter().take(15).cloned().collect::<Vec<_>>();
    evidence.push(ToolActivityEvidence::Error {
        code,
        message,
        details,
    });
    evidence
}

fn activity_error_presentation(message: &str) -> (String, Vec<ToolActivityErrorDetail>) {
    let fields = message
        .split("; ")
        .filter_map(|segment| {
            let (label, value) = segment.split_once(": ")?;
            let label = label.trim();
            let value = value.trim();
            if label.is_empty()
                || value.is_empty()
                || !label
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || character == '_')
            {
                return None;
            }
            Some((label, value))
        })
        .take(8)
        .collect::<Vec<_>>();
    let recognized = fields.iter().any(|(label, _)| {
        matches!(
            *label,
            "code" | "message" | "reason" | "how_to_get" | "hint"
        )
    });
    if fields.len() < 2 || !recognized {
        return (
            bounded_activity_detail(message).unwrap_or_else(|| "Tool operation failed".to_owned()),
            Vec::new(),
        );
    }

    let primary_index = fields
        .iter()
        .position(|(label, _)| *label == "message")
        .or_else(|| fields.iter().position(|(label, _)| *label == "reason"))
        .unwrap_or(0);
    let primary = bounded_activity_detail(fields[primary_index].1)
        .unwrap_or_else(|| "Tool operation failed".to_owned());
    let details = fields
        .into_iter()
        .enumerate()
        .filter(|(index, _)| *index != primary_index)
        .filter_map(|(_, (label, value))| {
            Some(ToolActivityErrorDetail {
                label: bounded_activity_detail(label)?,
                value: bounded_activity_detail(value)?,
            })
        })
        .collect();
    (primary, details)
}

fn bounded_activity_detail(value: &str) -> Option<String> {
    const MAX_CHARS: usize = 240;
    let mut normalized = String::new();
    let mut previous_space = false;
    for character in value.trim().chars() {
        let character = if character.is_control() || character.is_whitespace() {
            ' '
        } else {
            character
        };
        if character == ' ' {
            if previous_space {
                continue;
            }
            previous_space = true;
        } else {
            previous_space = false;
        }
        normalized.push(character);
    }
    if normalized.is_empty() {
        return None;
    }
    if normalized.chars().count() > MAX_CHARS {
        normalized = normalized
            .chars()
            .take(MAX_CHARS - 1)
            .chain(['…'])
            .collect();
    }
    Some(normalized)
}

#[cfg(test)]
mod activity_detail_tests {
    use super::*;

    #[test]
    fn internal_tool_evidence_is_bounded_and_selective() {
        assert_eq!(
            internal_tool_activity_evidence(
                SKILL_READ_TOOL_NAME,
                &serde_json::json!({ "name": "rust-workflow" }),
            ),
            vec![ToolActivityEvidence::Note {
                text: "rust-workflow".to_owned()
            }]
        );
        assert!(internal_tool_activity_evidence(
            "unknown_tool",
            &serde_json::json!({ "secret": "must-not-render" }),
        )
        .is_empty());
    }

    #[test]
    fn terminal_evidence_includes_the_real_tool_error() {
        let evidence = tool_terminal_activity_evidence(
            &[ToolActivityEvidence::File {
                operation: orchestral_core::agent_protocol::wire::ToolFileActivityKind::Create,
                path: "src/new.rs".to_owned(),
                diff: Vec::new(),
                diff_omitted: 0,
            }],
            &ToolOutcome::Rejected {
                code: "patch_invalid".to_owned(),
                message: "Add File lines must start with '+'".to_owned(),
            },
        );
        assert_eq!(
            evidence,
            vec![
                ToolActivityEvidence::File {
                    operation: orchestral_core::agent_protocol::wire::ToolFileActivityKind::Create,
                    path: "src/new.rs".to_owned(),
                    diff: Vec::new(),
                    diff_omitted: 0,
                },
                ToolActivityEvidence::Error {
                    code: "patch_invalid".to_owned(),
                    message: "Add File lines must start with '+'".to_owned(),
                    details: Vec::new(),
                }
            ]
        );
    }

    #[test]
    fn terminal_evidence_separates_actionable_error_details() {
        let evidence = tool_terminal_activity_evidence(
            &[],
            &ToolOutcome::Failed {
                code: "mcp_tool_error".to_owned(),
                message: "reason: schema omitted; how_to_get: Call search_capabilities; message: repo must be alphanumeric; how_to_get: Rerun with include_schema=true".to_owned(),
                retryable: false,
            },
        );
        assert_eq!(
            evidence,
            vec![ToolActivityEvidence::Error {
                code: "mcp_tool_error".to_owned(),
                message: "repo must be alphanumeric".to_owned(),
                details: vec![
                    ToolActivityErrorDetail {
                        label: "reason".to_owned(),
                        value: "schema omitted".to_owned(),
                    },
                    ToolActivityErrorDetail {
                        label: "how_to_get".to_owned(),
                        value: "Call search_capabilities".to_owned(),
                    },
                    ToolActivityErrorDetail {
                        label: "how_to_get".to_owned(),
                        value: "Rerun with include_schema=true".to_owned(),
                    },
                ],
            }]
        );
    }
}
