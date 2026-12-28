use super::*;
use std::borrow::Cow;

pub(super) fn denied_outcome() -> ToolOutcome {
    ToolOutcome::Rejected {
        code: "approval_denied".into(),
        message: "Host denied this operation. Do not retry it by other means. Only read-only inspection tools remain available for this Run. Report the limitation.".into(),
    }
}

// An approval belongs to a single invocation, but an alternative spelling of
// the same effect can look routine to the planner. After denial, use only the
// Host's declared observation tools until the user starts another Run.
// Derive authority from durable resolutions, never model-visible result text.
pub(super) fn approval_denied(events: &[AgentEventDraft]) -> bool {
    events.iter().rev().any(|event| {
        matches!(
            event.payload,
            AgentEvent::RequestResolved {
                resolution: RequestResolution::Approval {
                    decision: ApprovalDecision::Deny,
                    ..
                },
                ..
            }
        )
    })
}

pub(super) fn run_restricted(inner: &GenericInner, run_id: &RunId) -> bool {
    inner
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .runs
        .get(run_id)
        .is_none_or(|run| approval_denied(&run.durable_events))
}

fn observation_or_input(inner: &GenericInner, name: &str) -> bool {
    match name {
        REQUEST_INPUT_TOOL_NAME | SKILL_READ_TOOL_NAME => true,
        WORKFLOW_TOOL_NAME => false,
        _ => inner
            .tools
            .as_ref()
            .is_some_and(|tools| tools.runtime.observation_only(name)),
    }
}

pub(super) fn available_tools<'a>(
    inner: &GenericInner,
    tools: &'a [ModelToolDefinition],
    restricted: bool,
) -> Cow<'a, [ModelToolDefinition]> {
    if !restricted {
        return Cow::Borrowed(tools);
    }
    Cow::Owned(
        tools
            .iter()
            .filter(|tool| observation_or_input(inner, &tool.name))
            .cloned()
            .collect(),
    )
}

pub(super) fn restricted_batch<'a>(
    inner: &GenericInner,
    mut names: impl Iterator<Item = &'a str>,
) -> Option<AgentFailure> {
    if names.any(|name| !observation_or_input(inner, name)) {
        return Some(agent_failure("run_restricted",
            "After Host denial, only read-only inspection is permitted in this Run. Report the limitation without attempting the denied operation again", false));
    }
    None
}

pub(super) async fn preflight_calls(
    inner: &GenericInner,
    unresolved: &effect_guard::UnresolvedEffects,
    run_id: &RunId,
    calls: &[(PendingModelToolCall, serde_json::Value)],
    skills_available: bool,
) -> Result<bool, AgentFailure> {
    if run_restricted(inner, run_id) {
        if let Some(failure) =
            restricted_batch(inner, calls.iter().map(|(call, _)| call.name.as_str()))
        {
            return Err(failure);
        }
    }
    let mut needs_observations = false;
    for (call, arguments) in calls {
        match call.name.as_str() {
            REQUEST_INPUT_TOOL_NAME => {
                if !inner.config.input_requests_enabled {
                    return Err(agent_failure(
                        "input_requests_disabled",
                        "the Host does not accept model-requested input in this Agent",
                        false,
                    ));
                }
                parse_input_request(arguments.clone())?;
            }
            SKILL_READ_TOOL_NAME if !skills_available => {
                return Err(agent_failure(
                    "skill_catalog_unavailable",
                    "model requested a Skill read without a bound Skill catalog",
                    false,
                ))
            }
            SKILL_READ_TOOL_NAME => continue,
            WORKFLOW_TOOL_NAME => {
                if inner
                    .tools
                    .as_ref()
                    .and_then(|tools| tools.workflow.as_ref())
                    .is_none()
                {
                    return Err(agent_failure(
                        "workflow_unavailable",
                        "the Host has no bound Workflow strategy",
                        false,
                    ));
                }
                // Workflow owns its model attempt and reserves a variable
                // number of inner calls. Its durable start fence is singular.
                if calls.len() != 1 {
                    return Err(agent_failure(
                        "workflow_batch_invalid",
                        "submit Workflow as the only Tool in this model step",
                        false,
                    ));
                }
            }
            name => {
                let tools = inner.tools.as_ref().ok_or_else(|| {
                    agent_failure(
                        "tool_runtime_unavailable",
                        "model requested an effect Tool but this Agent has no Host Tool runtime",
                        false,
                    )
                })?;
                let Some(tool_id) = tools.runtime.resolve_tool_id(name).map_err(|error| {
                    agent_failure("tool_runtime_unavailable", error.to_string(), true)
                })?
                else {
                    return Err(unknown_tool(name));
                };
                needs_observations |= tools.runtime.requires_model_observations(&ToolInvocation {
                    run_id: run_id.clone(),
                    call_id: ToolCallId::new(call.call_id.as_str()),
                    tool_id,
                    arguments: arguments.clone(),
                });
                unresolved
                    .check(tools.runtime.as_ref(), name, arguments)
                    .await?;
            }
        }
    }
    if let Some(failure) = batch_argument_failure(
        inner,
        calls.iter().map(|(call, args)| (call.name.as_str(), args)),
    )
    .map_err(|error| agent_failure("tool_runtime_unavailable", error.to_string(), true))?
    {
        return Err(failure);
    }
    Ok(needs_observations)
}

pub(super) fn tool_arguments(
    message: &ModelMessage,
) -> impl Iterator<Item = (&str, &serde_json::Value)> + Clone {
    message.content.iter().filter_map(|content| match content {
        ModelContent::ToolCall {
            name, arguments, ..
        } => Some((name.as_str(), arguments)),
        _ => None,
    })
}

/// Run after name, restriction and unresolved-effect checks. A read-only
/// batch can still return useful independent results. Once a sibling may
/// write, a malformed call must not leave the batch partially dispatched.
pub(super) fn batch_argument_failure<'a>(
    inner: &GenericInner,
    calls: impl Iterator<Item = (&'a str, &'a serde_json::Value)> + Clone,
) -> Result<Option<AgentFailure>, ToolRuntimeError> {
    let Some(tools) = &inner.tools else {
        return Ok(None);
    };
    if calls.clone().nth(1).is_none()
        || calls
            .clone()
            .all(|(name, _)| observation_or_input(inner, name))
    {
        return Ok(None);
    }
    for (index, (name, args)) in calls.enumerate() {
        let reason = match name {
            REQUEST_INPUT_TOOL_NAME | WORKFLOW_TOOL_NAME => continue,
            SKILL_READ_TOOL_NAME => (!skills::skill_arguments_valid(args))
                .then(|| "expected a non-empty name and no other fields".to_owned()),
            _ => {
                let Some(id) = tools.runtime.resolve_tool_id(name)? else {
                    return Ok(Some(unknown_tool(name)));
                };
                tools
                    .runtime
                    .batch_argument_error(&id, args)?
                    .map(|error| error.message)
            }
        };
        if let Some(reason) = reason {
            return Ok(Some(agent_failure(
                "input_schema_violation",
                format!(
                    "Invalid arguments for call {} ({name}): {reason}",
                    index + 1
                ),
                false,
            )));
        }
    }
    Ok(None)
}

/// Only a first excess made entirely of passive reads may be corrected.
/// Use the persisted observation and the count *at that boundary* so a new
/// call ID, a context retry or a restart cannot replenish the opportunity.
/// This is called on the live path only after the hard batch check fails.
pub(super) fn oversized_read_rejection(
    inner: &GenericInner,
    stored: &StoredGenericAgentRun,
    round: u64,
) -> Option<AgentFailure> {
    let limits = &stored.registration.request.run.spec.limits;
    let policy = inner.config.continuation;
    let limit = policy.effective_tool_calls(limits.max_tool_calls)?;
    let runtime = &inner.tools.as_ref()?.runtime;
    if policy
        .effective_model_steps(limits.max_model_steps)
        .is_some_and(|steps| round.saturating_add(1) >= steps)
    {
        // The very last model step cannot issue a smaller batch.
        return None;
    }
    let mut left = None;
    for record in &stored.records {
        match &record.payload {
            GenericCheckpointEvent::LoopBoundaryCommitted {
                tool_call_count, ..
            } => {
                left = limit.checked_sub(*tool_call_count);
            }
            GenericCheckpointEvent::ModelAttemptObserved {
                round: at,
                observation,
                ..
            } if matches!(
                observation.finish_reason,
                ModelFinishReason::ToolCalls | ModelFinishReason::Stop
            ) =>
            {
                let remaining = left?;
                let calls = &observation.tool_calls;
                if calls.len() as u64 <= remaining {
                    continue;
                }
                if !calls.iter().all(|call| {
                    consumes_tool_call(&call.name)
                        && call.name != WORKFLOW_TOOL_NAME
                        && runtime.observation_only(&call.name)
                }) {
                    continue;
                }
                if *at != round || remaining == 0 {
                    return None;
                }
                return Some(agent_failure(
                    "tool_batch_over_budget",
                    format!(
                        "Requested {} reads with {remaining} tool calls remaining in this run. Use fewer calls within the budget or answer with any gaps",
                        calls.len()
                    ),
                    false,
                ));
            }
            _ => {}
        }
    }
    None
}

pub(super) fn unknown_tool(name: &str) -> AgentFailure {
    agent_failure(
        "tool_not_found",
        format!("model requested an unknown Tool: {name}"),
        false,
    )
}

pub(super) fn rejected_call(call_id: &ModelToolCallId, failure: &AgentFailure) -> ModelContent {
    let message = format!(
        "{}. No calls in this batch ran. Choose from the available tools and correct the batch.",
        failure.message
    );
    ModelContent::ToolResult {
        call_id: call_id.clone(),
        result: serde_json::json!({"status":"rejected","code":failure.code,"message":message}),
        is_error: true,
    }
}

/// Only the provider's per-response ceiling may be corrected. The Run's
/// cumulative limits are checked separately before the next model round.
/// Count observations, not in-memory retries, so restart cannot reset this.
pub(super) fn first_truncated_batch(
    inner: &GenericInner,
    request: &AgentStartRequest,
    round: u64,
    calls: &[PendingModelToolCall],
) -> bool {
    if !calls.iter().any(|call| {
        !call.ended
            || serde_json::from_str::<serde_json::Value>(&call.arguments)
                .is_err_and(|error| error.is_eof())
    }) {
        return false;
    }
    first_truncation(inner, request, round)
}

pub(super) fn first_truncation(
    inner: &GenericInner,
    request: &AgentStartRequest,
    round: u64,
) -> bool {
    let Ok(Some(stored)) = super::context_anchor::context_checkpoint(inner, request) else {
        return false;
    };
    !stored.records.iter().any(|record| {
        matches!(
            &record.payload,
            GenericCheckpointEvent::ModelAttemptObserved { round: prior, observation, .. }
            if *prior < round && observation.finish_reason == ModelFinishReason::Length
        )
    })
}

/// The original bytes belong only in the private observation. Never replay
/// partial JSON or the opaque continuation that may also contain it. Keep
/// paired IDs in history and explain the redaction to the next model step.
pub(super) fn reject_truncated_batch(
    calls: &[PendingModelToolCall],
    tool_call_count: u64,
) -> (ModelMessage, ToolBatchExecution) {
    let failure = agent_failure(
        "tool_arguments_truncated",
        "The output limit interrupted Tool arguments. Arguments were omitted. Submit shorter complete calls",
        false,
    );
    let assistant = ModelMessage {
        role: ModelRole::Assistant,
        content: calls
            .iter()
            .map(|call| ModelContent::ToolCall {
                call_id: call.call_id.clone(),
                name: call.name.clone(),
                arguments: serde_json::json!({}),
                extensions: call.extensions.clone(),
            })
            .collect(),
    };
    (
        assistant,
        rejected_calls(calls.iter(), &failure, tool_call_count),
    )
}

/// Return one paired rejection for every proposed call. No tool has run, and
/// the next request still passes through normal model and budget accounting.
pub(super) fn rejected_batch(
    calls: &[(PendingModelToolCall, serde_json::Value)],
    failure: &AgentFailure,
    tool_call_count: u64,
) -> ToolBatchExecution {
    rejected_calls(calls.iter().map(|(call, _)| call), failure, tool_call_count)
}

fn rejected_calls<'a>(
    calls: impl Iterator<Item = &'a PendingModelToolCall>,
    failure: &AgentFailure,
    tool_call_count: u64,
) -> ToolBatchExecution {
    let tool_results = calls
        .map(|call| rejected_call(&call.call_id, failure))
        .collect();
    ToolBatchExecution::Completed {
        tool_results,
        tool_call_count,
        retained_artifacts: Vec::new(),
        supporting_event_ids: Vec::new(),
        failure: None,
    }
}

/// Compare semantic calls and errors, ignoring per-attempt call IDs.
/// Successful observations, transient failures and new input break a streak.
#[derive(Default)]
pub(super) struct RepeatedErrors {
    calls: Vec<(String, serde_json::Value)>,
    errors: Vec<serde_json::Value>,
    count: usize,
}

impl RepeatedErrors {
    pub(super) fn would_repeat(&self, message: &ModelMessage) -> bool {
        self.count >= 3
            && tool_arguments(message)
                .eq(self.calls.iter().map(|(name, args)| (name.as_str(), args)))
    }

    // Only split a batch of Host-attested observations. A writer in either
    // batch could itself change a later call's precondition. For those
    // batches keep the original whole-batch stop, even for a changed read.
    pub(super) async fn repeated_reads(
        &self,
        inner: &GenericInner,
        run_id: &RunId,
        calls: &[(PendingModelToolCall, serde_json::Value)],
    ) -> Option<BTreeSet<ToolCallId>> {
        let mut skipped = BTreeSet::new();
        if self.count < 3 {
            return None;
        }
        let tools = inner.tools.as_ref().filter(|tools| {
            self.calls
                .iter()
                .all(|(name, _)| tools.runtime.observation_only(name))
                && calls
                    .iter()
                    .all(|(call, _)| tools.runtime.observation_only(&call.name))
        })?;

        for (call, arguments) in calls {
            let Some((_, error)) = self
                .calls
                .iter()
                .zip(&self.errors)
                .find(|((name, args), _)| name == &call.name && args == arguments)
            else {
                continue;
            };
            let call_id = ToolCallId::new(call.call_id.as_str());
            if let (Ok(Some(tool_id)), Some(code)) = (
                tools.runtime.resolve_tool_id(&call.name),
                error["code"].as_str(),
            ) {
                let invocation = ToolInvocation {
                    run_id: run_id.clone(),
                    call_id: call_id.clone(),
                    tool_id,
                    arguments: arguments.clone(),
                };
                if tools
                    .runtime
                    .failed_read_changed(invocation, &tools.run_grant, code)
                    .await
                {
                    continue;
                }
            }
            skipped.insert(call_id);
        }
        Some(skipped)
    }

    pub(super) fn observe(&mut self, message: &ModelMessage, results: &[ModelContent]) {
        let mut errors = Vec::new();
        for item in results {
            let ModelContent::ToolResult {
                result,
                is_error: true,
                ..
            } = item
            else {
                *self = Self::default();
                return;
            };
            if !matches!(
                serde_json::from_value::<ToolOutcome>(result.clone()),
                Ok(ToolOutcome::Rejected { .. }
                    | ToolOutcome::Failed {
                        retryable: false,
                        ..
                    })
            ) {
                *self = Self::default();
                return;
            }
            errors.push(result.clone());
        }
        let calls: Vec<_> = tool_arguments(message)
            .map(|(name, args)| (name.to_owned(), args.clone()))
            .collect();
        if self.calls == calls && self.errors == errors {
            self.count += 1;
        } else {
            *self = Self {
                calls,
                errors,
                count: 1,
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn call(id: &str, path: &str) -> ModelMessage {
        ModelMessage {
            role: ModelRole::Assistant,
            content: vec![ModelContent::ToolCall {
                call_id: ModelToolCallId::new(id),
                name: "read".to_owned(),
                arguments: json!({"path":path}),
                extensions: Default::default(),
            }],
        }
    }

    #[test]
    fn repeated_nonretryable_errors_stop_only_unchanged_batches() {
        let mut guard = RepeatedErrors::default();
        for id in ["a", "b", "c"] {
            let message = call(id, "one");
            assert!(!guard.would_repeat(&message));
            guard.observe(&message,&[ModelContent::ToolResult {
                call_id:ModelToolCallId::new(id),
                result:json!({"status":"failed","code":"missing","message":"file missing","retryable":false}),
                is_error:true,
            }]);
        }
        assert!(guard.would_repeat(&call("d", "one")));
        assert!(!guard.would_repeat(&call("d", "two")));
        for _ in 0..5 {
            guard.observe(&call("d","one"), &[ModelContent::ToolResult {
                call_id:ModelToolCallId::new("d"),
                result: json!({"status":"failed","code":"busy","message":"file busy","retryable":true}),
                is_error:true,
            }]);
        }
        assert!(!guard.would_repeat(&call("e", "one")));
    }
}
