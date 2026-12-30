use super::*;
use crate::session_context::observed_prefix::ObservedPrefixAnchor;
use std::borrow::Cow;

/// A silent limit during active work permits one fresh decision. A partial
/// answer permits only a final rewrite, including after that decision.
/// Never carry the draft or opaque state forward.
#[derive(Debug, Clone, Copy)]
pub(super) enum OutputRecovery {
    Resume,
    Redraft { target_chars: usize },
}

impl OutputRecovery {
    pub(super) fn after(text: &str, tool_call_count: u64) -> Self {
        // Earlier sessions can provide evidence for a follow-up answer.
        // They cannot by themselves reopen actions for this Run.
        if text.is_empty() && tool_call_count > 0 {
            return Self::Resume;
        }
        // Leave headroom for non-visible usage without changing the budget.
        Self::Redraft {
            target_chars: (text.chars().count() / 2).max(160),
        }
    }

    pub(super) fn text_only(self) -> bool {
        matches!(self, Self::Redraft { .. })
    }
}

fn affordable_tools(
    tools: &[ModelToolDefinition],
    remaining: Option<u64>,
) -> Cow<'_, [ModelToolDefinition]> {
    let Some(left @ 0..=1) = remaining else {
        return Cow::Borrowed(tools);
    };
    // A Workflow needs room for its first action after the outer call.
    // Input and bound Skill reads do not consume the execution budget.
    let fits = |tool: &ModelToolDefinition| {
        !consumes_tool_call(&tool.name) || (left == 1 && tool.name != WORKFLOW_TOOL_NAME)
    };
    if tools.iter().all(fits) {
        Cow::Borrowed(tools)
    } else {
        Cow::Owned(tools.iter().filter(|tool| fits(tool)).cloned().collect())
    }
}

/// Use the identical definition set for selection, accounting, dispatch
/// and WAL replay. A constrained Run must not spend its remaining hard
/// input or cost allowance on optional tool definitions.
pub(super) struct RoundTools<'a> {
    pub(super) definitions: Cow<'a, [ModelToolDefinition]>,
    pub(super) final_instruction: Option<String>,
    notice_steps: Option<u64>,
    notice_calls: Option<u64>,
    suppressed: bool,
}

pub(super) fn format_exit_ids(ids: &BTreeSet<u64>) -> String {
    ids.iter()
        .map(|id| format!("session_id={id}"))
        .collect::<Vec<_>>()
        .join(", ")
}

impl<'a> RoundTools<'a> {
    pub(super) fn new(
        inner: &GenericInner,
        request: &AgentStartRequest,
        tools: &'a [ModelToolDefinition],
        round: u64,
        tool_call_count: u64,
        recovery: Option<OutputRecovery>,
    ) -> Self {
        let limits = &request.run.spec.limits;
        // continuation_limit rejects a batch before dispatch on the last
        // model step. Don't offer actions the Host can no longer perform.
        let limit = inner
            .config
            .continuation
            .effective_model_steps(limits.max_model_steps);
        let steps_after_this = limit.and_then(|cap| cap.checked_sub(round));
        let final_instruction = if let Some(OutputRecovery::Redraft { target_chars }) = recovery {
            Some(format!(
                "The previous answer ran out of output space. Answer directly from the evidence already gathered. This is the last request. Give a concise standalone answer aiming for at most {target_chars} characters. Prioritize the requested deliverables and disclose any gaps. Omit preamble, repeated investigation and process narration. No tools."
            ))
        } else if steps_after_this == Some(0) && !tools.is_empty() {
            Some("This is the last model step. No further tools can run. Answer from the available evidence. Explicitly identify unfinished work, failed checks and anything unverified.".to_owned())
        } else {
            None
        };
        if final_instruction.is_none() {
            let remaining = inner
                .config
                .continuation
                .effective_tool_calls(limits.max_tool_calls)
                .map(|cap| cap.saturating_sub(tool_call_count));
            let definitions = affordable_tools(tools, remaining);
            let final_instruction = if !tools.is_empty() && definitions.is_empty() {
                Some("No more tools can run within the tool call budget. Answer from the available evidence and identify unfinished work, failed checks and anything unverified.".to_owned())
            } else if let Some(OutputRecovery::Resume) = recovery {
                Some("The previous request hit the output limit before producing an answer or action. Use recorded results without repeating completed actions. Take the next necessary step or answer concisely.".to_owned())
            } else {
                None
            };
            // The last step is answer-only. Describe opportunities to request
            // tools, not the number of calls or a guarantee of dispatch.
            let notices_enabled = (matches!(remaining, Some(1..=2))
                || matches!(steps_after_this, Some(1..=3)))
                && final_instruction.is_none()
                && !definitions.is_empty()
                && remaining != Some(0)
                && limits.max_input_tokens.is_none()
                && limits.max_cost.is_none()
                && inner.backend.descriptor().supports_tool_suppression();
            let notice_steps = steps_after_this.filter(|left| {
                notices_enabled
                    && matches!(left, 1..=3)
                    && (*left != 3 || remaining.is_none_or(|calls| calls >= 3))
            });
            // Below the three-call observe/edit/verify budget, even one
            // ordinary batch can exhaust the entire Run before it executes.
            let notice_calls = remaining.filter(|calls| {
                notices_enabled
                    && matches!(calls, 1..=2)
                    && definitions
                        .iter()
                        .any(|tool| consumes_tool_call(&tool.name))
            });
            return Self {
                final_instruction,
                notice_steps,
                notice_calls,
                definitions,
                suppressed: false,
            };
        }
        let suppressed = !tools.is_empty()
            && limits.max_input_tokens.is_none()
            && limits.max_cost.is_none()
            && inner.backend.descriptor().supports_tool_suppression();
        Self {
            definitions: Cow::Borrowed(if suppressed { tools } else { &[] }),
            final_instruction,
            notice_steps: None,
            notice_calls: None,
            suppressed,
        }
    }

    // Late in a run the model needs to finish checks or answer, rather
    // than start a new investigation in response to a failed check.
    pub(super) fn can_plan_repair(&self) -> bool {
        self.notice_steps.is_none()
            && self.final_instruction.is_none()
            && !self.definitions.is_empty()
    }

    pub(super) fn can_collect_exits(&self, inner: &GenericInner) -> bool {
        self.final_instruction.is_none()
            && self.definitions.iter().any(|t| t.name == "write_stdin")
            && inner.tools.as_ref().is_some_and(|tools| {
                matches!(tools.runtime.resolve_tool_id("write_stdin"), Ok(Some(id)) if id.as_str() == crate::tools::WRITE_STDIN_ID)
            })
    }

    // Pin and meter the instruction only for this request. Reconstruct the
    // same bytes from its private trace when validating an interrupted attempt.
    pub(super) fn instruction(&self, pending: &BTreeSet<u64>) -> Option<String> {
        if self.final_instruction.is_some() || pending.is_empty() {
            return self.final_instruction.clone();
        }
        Some(format!(
            "Pending exits in this Run only: {}. Collect them with write_stdin (wait_all accepts up to 16 IDs per call) before finishing. Never relaunch or transfer these IDs to a scheduled turn. Respect the latest user instruction.",
            format_exit_ids(pending)
        ))
    }

    pub(super) fn step_notice(&self, history: &test_reports::TestHistory) -> Option<String> {
        history.with_scope(self.budget_notice(history))
    }

    fn budget_notice(&self, history: &test_reports::TestHistory) -> Option<String> {
        let steps = self.model_step_notice(history);
        let Some(calls) = self.notice_calls else {
            return steps.map(str::to_owned);
        };
        let mut notice = format!(
            "Remaining tool calls for this run: {calls}. Each call counts separately, including polls. An oversized batch will not run and can end the task."
        );
        let exempt = self
            .definitions
            .iter()
            .filter(|tool| !consumes_tool_call(&tool.name))
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>();
        if !exempt.is_empty() {
            notice.push_str(" Exempt from this count: ");
            notice.push_str(&exempt.join(", "));
            notice.push('.');
        }
        if let Some(steps) = steps {
            notice.push(' ');
            notice.push_str(steps);
        }
        Some(notice)
    }

    fn model_step_notice(&self, history: &test_reports::TestHistory) -> Option<&'static str> {
        match self.notice_steps? {
            3 => Some(concat!(
                "At most three more responses can request tools, including this one. ",
                "Group independent observations now when safe. ",
                "Allow separate rounds for changes and verification if needed."
            )),
            2 => Some("You have at most two more responses that can request tools, including this one. Leave room to verify changes."),
            1 if !history.fresh.is_empty() => Some(concat!(
                "Last tool opportunity. Editing now can invalidate recorded tests. ",
                "Finish required work and disclose any remaining gaps."
            )),
            1 => Some("This is your last opportunity to request tools. Prioritize any required checks. Only a final answer can follow."),
            _ => None,
        }
    }

    pub(super) fn request(
        &self,
        request: &AgentStartRequest,
        round: u64,
        messages: &[ModelMessage],
        max_output_tokens: Option<u64>,
    ) -> ModelRequest {
        let mut model = model_request_for_round(
            request,
            round,
            messages,
            &self.definitions,
            max_output_tokens,
        );
        if self.suppressed {
            model.suppress_tool_calls();
        }
        model
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct ModelContextBudget<'a> {
    pub(super) recheck_notice: Option<&'static str>,
    pub(super) empty_test_reports: Option<&'a BTreeSet<ModelToolCallId>>,
    pub(super) ambiguous_test_reports: Option<&'a BTreeSet<ModelToolCallId>>,
    pub(super) round_instruction: Option<&'a str>,
    pub(super) step_notice: Option<&'a str>,
    pub(super) remaining_input_tokens: Option<u64>,
    /// A smaller per-request capacity after a backend rejection, distinct
    /// from cumulative Run token/cost limits.
    pub(super) input_capacity_tokens: Option<u64>,
    /// Preferred recovery compaction size, which may be relaxed only within
    /// input_capacity_tokens and the cumulative Run budget.
    pub(super) input_compaction_target_tokens: Option<u64>,
    pub(super) reserved_output_tokens: Option<u64>,
    pub(super) replay_all_history: Option<bool>,
    pub(super) observed_prefix: Option<&'a ObservedPrefixAnchor>,
}

pub(super) fn backend_context_limit(inner: &GenericInner) -> u64 {
    inner
        .backend
        .descriptor()
        .capabilities
        .max_context_tokens
        .unwrap_or(inner.config.max_context_tokens)
        .min(inner.config.max_context_tokens)
}

pub(super) fn context_output_cap(
    inner: &GenericInner,
    projection: &SessionContextProjection,
    preferred: u64,
) -> u64 {
    if inner.config.minimum_output_reserve_tokens.is_none() {
        return preferred;
    }
    let planned_input = projection
        .context_estimate
        .as_ref()
        .map(|estimate| estimate.tokens)
        .unwrap_or(projection.used_input_tokens);
    preferred.min(backend_context_limit(inner).saturating_sub(planned_input))
}

fn working_set_watermarks(input_budget: u64, preferred: Option<u64>) -> (u64, u64) {
    // Reserve ten percent of the effective input capacity for the next tool
    // result. An explicit Host preference may trigger maintenance earlier,
    // without turning that soft target into a smaller hard context limit.
    let high = preferred
        .unwrap_or_else(|| input_budget.saturating_sub(input_budget / 10))
        .min(input_budget)
        .max(1);
    (high, high.saturating_sub(high / 5).max(1))
}

pub(super) async fn project_model_context(
    inner: &GenericInner,
    request: &AgentStartRequest,
    model_definitions: &[ModelToolDefinition],
    run_skills: Option<&SkillRuntime>,
    initial_input: Option<ModelMessage>,
    through_session_seq: Option<u64>,
    budget: ModelContextBudget<'_>,
) -> Result<SessionContextProjection, SessionContextError> {
    if let Some(message) = initial_input {
        inner
            .session_journal
            .append(AgentSessionEventDraft {
                event_id: AgentSessionEventId::new(format!(
                    "generic-{}-input",
                    request.run.spec.run_id.as_str()
                )),
                session_id: request.run.spec.session_id.clone(),
                run_id: request.run.spec.run_id.clone(),
                payload: AgentSessionEvent::RunInputCommitted { message },
            })
            .await?;
    }
    let backend_context_limit = backend_context_limit(inner);
    let mut reserved_output_tokens = budget
        .reserved_output_tokens
        .unwrap_or(inner.config.reserved_output_tokens)
        .min(inner.config.reserved_output_tokens);
    let input_limit = budget
        .remaining_input_tokens
        .or(request.run.spec.limits.max_input_tokens)
        .into_iter()
        .chain(budget.input_capacity_tokens)
        .min();
    let mut active_input_limit = input_limit
        .into_iter()
        .chain(budget.input_compaction_target_tokens)
        .min();
    let mut recovery_ceiling_fallback =
        input_limit.filter(|ceiling| active_input_limit.is_some_and(|target| target < *ceiling));
    let mut system_message =
        system_message_for_run(&inner.config, run_skills, &request.run.spec.extensions);
    let mut trailing_system = None;
    if let Some(instruction) = budget.round_instruction {
        // Include this instruction before estimating and admitting input.
        let instruction = instruction.to_owned();
        if inner.backend.descriptor().supports_tool_suppression() {
            // The backend can take a final system instruction independently
            // of whether the Run can afford to retain the tool definitions.
            trailing_system = Some(instruction);
        } else if let Some(system) = &mut system_message {
            system
                .content
                .push(ModelContent::Text { text: instruction });
        } else {
            system_message = Some(ModelMessage::text(ModelRole::System, instruction));
        }
    }
    let allowed_skill_digests: std::collections::BTreeMap<_, _> = run_skills
        .map(|skills| {
            skills
                .catalog()
                .skills
                .iter()
                .map(|descriptor| (descriptor.skill_id.clone(), descriptor.digest.clone()))
                .collect()
        })
        .unwrap_or_default();
    let make_request = |reserved_output_tokens, input_limit: Option<u64>| SessionContextRequest {
        session_id: request.run.spec.session_id.clone(),
        current_run_id: request.run.spec.run_id.clone(),
        through_session_seq,
        system_message: system_message.clone(),
        tools: model_definitions.to_vec(),
        history_limit: inner.config.history_limit,
        max_context_tokens: input_limit
            .map(|limit| {
                limit
                    .saturating_add(reserved_output_tokens)
                    .min(backend_context_limit)
            })
            .unwrap_or(backend_context_limit),
        reserved_output_tokens,
        config_digest: inner.config_digest.clone(),
        allowed_skill_digests: allowed_skill_digests.clone(),
    };
    let context_engine = inner
        .context_engine
        .with_observed_prefix(
            &request.run.spec.run_id,
            &inner.config_digest,
            budget.observed_prefix,
        )
        .with_trailing_system(trailing_system)
        .with_test_reports(budget.empty_test_reports, budget.ambiguous_test_reports);

    // Summarizer model usage does not yet participate in the Run reservation
    // ledger. Never issue an unaccounted model request under a cumulative cap;
    // explicitly offline summarizers remain available for hard pressure.
    let usage_limited = request.run.spec.limits.max_input_tokens.is_some()
        || request.run.spec.limits.max_output_tokens.is_some()
        || request.run.spec.limits.max_cost.is_some();
    let session_compactor = inner
        .session_compactor
        .as_ref()
        .filter(|compactor| !usage_limited || !compactor.may_call_model());
    // A summary request consumes a backend call without advancing the decision
    // round. Under a step ceiling reserve those calls for the Agent, including
    // its final answer. Hard pressure can still use a local fallback.
    let offline_only = inner
        .config
        .continuation
        .effective_model_steps(request.run.spec.limits.max_model_steps)
        .is_some()
        && session_compactor.is_some_and(|c| c.may_call_model());

    let mut previous_overflow = None;
    let mut previous_watermark = None;
    let mut history_compactions = 0;
    let mut tried_smaller_reserve = false;
    loop {
        let policy = if request.run.spec.limits.max_input_tokens.is_some()
            || request.run.spec.limits.max_cost.is_some()
        {
            crate::session_context::ContextTokenPolicy::UpperBound
        } else {
            crate::session_context::ContextTokenPolicy::Planning
        };
        use crate::session_context::observed_prefix::HistorySource;
        let previous = |record: &orchestral_core::agent_session::AgentSessionRecord| {
            super::context_anchor::prior_input(inner, record)
        };
        let cached = |record: &orchestral_core::agent_session::AgentSessionRecord| {
            inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .previous_input
                .as_ref()
                .is_some_and(|(key, _)| key == &record.event_digest)
        };
        let history = match budget.replay_all_history {
            Some(true) => HistorySource::RecordedFull,
            Some(false) => HistorySource::Ordinary,
            None => HistorySource::Previous {
                lookup: &previous,
                cached: &cached,
            },
        };
        match context_engine
            .project_for_turn(
                make_request(reserved_output_tokens, active_input_limit),
                policy,
                history,
            )
            .await
        {
            Ok((mut projection, task_index)) => {
                let planned_tokens = projection
                    .context_estimate
                    .as_ref()
                    .map_or(projection.used_input_tokens, |estimate| estimate.tokens);
                let (high_watermark, low_watermark) = working_set_watermarks(
                    projection.input_budget_tokens,
                    inner.config.compaction_working_set_tokens,
                );
                // Deferred ranges describe history selection, not capacity
                // pressure: history_limit and the historical token allowance
                // can defer records even when the request fits comfortably.
                // In particular, resuming a long Session must not synchronously
                // summarize those records before serving its first user turn.
                if through_session_seq.is_none()
                    && !offline_only
                    && history_compactions < 8
                    && planned_tokens > high_watermark
                {
                    if let Some(compactor) = session_compactor {
                        if compactor
                            .has_working_set_candidate(
                                &request.run.spec.session_id,
                                &request.run.spec.run_id,
                            )
                            .await?
                        {
                            publish_telemetry(
                                inner,
                                &request.run.spec.run_id,
                                AgentTelemetryEnvelope {
                                    telemetry_id: TelemetryId::new(format!(
                                        "generic-{}-history-compaction-{history_compactions}",
                                        request.run.spec.run_id.as_str()
                                    )),
                                    run_id: request.run.spec.run_id.clone(),
                                    provider_seq: None,
                                    payload: AgentTelemetry::ProgressReported {
                                        message: format!(
                                            "Compacting conversation history ({planned_tokens} tokens, working-set target {high_watermark})"
                                        ),
                                        fraction: None,
                                    },
                                },
                            );
                            history_compactions += 1;
                            if compactor
                                .compact_history_for_working_set(
                                    &request.run.spec.session_id,
                                    &request.run.spec.run_id,
                                )
                                .await?
                                .is_some()
                            {
                                continue;
                            }
                        }
                    }
                }
                if through_session_seq.is_none()
                    && !offline_only
                    && planned_tokens > high_watermark
                    && previous_watermark.is_none_or(|previous| planned_tokens < previous)
                {
                    if let Some(compactor) = session_compactor {
                        previous_watermark = Some(planned_tokens);
                        let compacted = compactor
                            .compact_active_run_for_working_set(
                                &context_engine,
                                make_request(reserved_output_tokens, Some(low_watermark)),
                                policy,
                            )
                            .await?;
                        if compacted.is_some() {
                            publish_telemetry(
                                inner,
                                &request.run.spec.run_id,
                                AgentTelemetryEnvelope {
                                    telemetry_id: TelemetryId::new(format!(
                                        "generic-{}-context-watermark-{planned_tokens}-{high_watermark}",
                                        request.run.spec.run_id.as_str()
                                    )),
                                    run_id: request.run.spec.run_id.clone(),
                                    provider_seq: None,
                                    payload: AgentTelemetry::ProgressReported {
                                        message: format!(
                                            "Context compacted; recent tool results preserved ({planned_tokens} tokens, working-set target {high_watermark})"
                                        ),
                                        fraction: None,
                                    },
                                },
                            );
                            continue;
                        }
                    }
                }
                if policy == crate::session_context::ContextTokenPolicy::Planning {
                    // Only journal-backed input belongs to the reusable prefix.
                    // Meter optional suffixes against the unwrapped raw meter.
                    projection.planning = inner.context_engine.planning_trace(
                        &projection.messages,
                        model_definitions,
                        budget.observed_prefix,
                    )?;
                    for notice in [
                        budget.step_notice,
                        budget.recheck_notice,
                        task_index.as_deref(),
                    ]
                    .into_iter()
                    .flatten()
                    {
                        inner.context_engine.try_append_notice(
                            &mut projection,
                            model_definitions,
                            high_watermark,
                            notice,
                        );
                    }
                }
                return Ok(projection);
            }
            Err(SessionContextError::ContextOverflow {
                used,
                budget: input_budget,
            }) if through_session_seq.is_none() => {
                // Keep the current raw exchanges before changing their prefix
                // with a summary. This is a soft capacity decision under the
                // Planning policy, never a replacement for hard Run limits.
                if !tried_smaller_reserve {
                    tried_smaller_reserve = true;
                    if let Some(minimum) = inner.config.minimum_output_reserve_tokens {
                        let minimum = minimum.min(reserved_output_tokens);
                        let available = backend_context_limit.saturating_sub(used);
                        if available >= minimum
                            && available < reserved_output_tokens
                            && input_limit.is_none_or(|limit| used <= limit)
                        {
                            // The new input budget is exactly the already
                            // measured candidate: do not use the extra room
                            // to pull more old history into this request.
                            reserved_output_tokens = available;
                            continue;
                        }
                    }
                }
                let Some(compactor) = session_compactor else {
                    return Err(SessionContextError::ContextOverflow {
                        used,
                        budget: input_budget,
                    });
                };
                if previous_overflow.is_some_and(|previous| used >= previous) {
                    if let Some(ceiling) = recovery_ceiling_fallback.take() {
                        active_input_limit = Some(ceiling);
                        previous_overflow = None;
                        continue;
                    }
                    return Err(SessionContextError::ContextOverflow {
                        used,
                        budget: input_budget,
                    });
                }
                previous_overflow = Some(used);
                publish_telemetry(
                    inner,
                    &request.run.spec.run_id,
                    AgentTelemetryEnvelope {
                        telemetry_id: TelemetryId::new(format!(
                            "generic-{}-context-pressure-{used}-{input_budget}",
                            request.run.spec.run_id.as_str()
                        )),
                        run_id: request.run.spec.run_id.clone(),
                        provider_seq: None,
                        payload: AgentTelemetry::ProgressReported {
                            message: format!(
                                "Compacting context ({used} tokens exceed the {input_budget}-token input budget)"
                            ),
                            fraction: None,
                        },
                    },
                );
                let pressure_request = make_request(reserved_output_tokens, active_input_limit);
                let compacted = if offline_only {
                    compactor
                        .compact_without_model(&context_engine, pressure_request, policy)
                        .await?
                } else {
                    compactor
                        .compact_active_run_for_context(&context_engine, pressure_request, policy)
                        .await?
                };
                if compacted.is_none() {
                    // Required facts may exceed the preferred half-budget.
                    // Try compaction once within the smaller durable ceiling;
                    // this never grants an unchanged rejected request or a
                    // larger cumulative Run token/cost reservation.
                    if let Some(ceiling) = recovery_ceiling_fallback.take() {
                        active_input_limit = Some(ceiling);
                        previous_overflow = None;
                        continue;
                    }
                    return Err(SessionContextError::ContextOverflow {
                        used,
                        budget: input_budget,
                    });
                }
                let compacted_seq = compacted
                    .as_ref()
                    .expect("compaction presence was checked")
                    .session_seq;
                publish_telemetry(
                    inner,
                    &request.run.spec.run_id,
                    AgentTelemetryEnvelope {
                        telemetry_id: TelemetryId::new(format!(
                            "generic-{}-context-compacted-{compacted_seq}",
                            request.run.spec.run_id.as_str()
                        )),
                        run_id: request.run.spec.run_id.clone(),
                        provider_seq: None,
                        payload: AgentTelemetry::ProgressReported {
                            message: "Context compacted; continuing".to_owned(),
                            fraction: None,
                        },
                    },
                );
            }
            Err(error) => return Err(error),
        }
    }
}

pub(super) async fn project_model_messages(
    inner: &GenericInner,
    request: &AgentStartRequest,
    model_definitions: &[ModelToolDefinition],
    run_skills: Option<&SkillRuntime>,
    initial_input: Option<ModelMessage>,
    through_session_seq: Option<u64>,
    remaining_input_tokens: Option<u64>,
) -> Result<Vec<ModelMessage>, SessionContextError> {
    // This wrapper is used by recovery, not the live per-round loop. Resolve
    // durable evidence once for the current-head projection; historical
    // attempts use replay_started_context with their original trace instead.
    let anchor = if through_session_seq.is_none() {
        observed_prefix_for_run(inner, request)?
    } else {
        None
    };
    let recovery = if through_session_seq.is_none() {
        super::context_recovery::context_recovery_for_run(inner, request)?
    } else {
        None
    };
    project_model_context(
        inner,
        request,
        model_definitions,
        run_skills,
        initial_input,
        through_session_seq,
        ModelContextBudget {
            recheck_notice: None,
            empty_test_reports: None,
            ambiguous_test_reports: None,
            round_instruction: None,
            step_notice: None,
            remaining_input_tokens,
            input_capacity_tokens: recovery
                .as_ref()
                .and_then(|recovery| recovery.input_capacity_tokens()),
            input_compaction_target_tokens: recovery
                .as_ref()
                .and_then(|recovery| recovery.compaction_target_tokens()),
            reserved_output_tokens: recovery
                .as_ref()
                .and_then(|recovery| recovery.output_budget_tokens),
            replay_all_history: None,
            observed_prefix: anchor.as_ref(),
        },
    )
    .await
    .map(|projection| projection.messages)
}

pub(super) async fn account_summary_usage<F: std::future::Future>(
    future: F,
    total: &mut ModelUsage,
) -> F::Output {
    let (output, usage) = crate::session_context::collect_summary_usage(future).await;
    for observed in usage {
        merge_usage(total, observed);
    }
    output
}

pub(super) async fn project_committed_model_messages(
    inner: &GenericInner,
    request: &AgentStartRequest,
    model_definitions: &[ModelToolDefinition],
    run_skills: Option<&SkillRuntime>,
    total_usage: &mut ModelUsage,
) -> Result<Vec<ModelMessage>, AgentFailure> {
    account_summary_usage(
        project_model_messages(
            inner,
            request,
            model_definitions,
            run_skills,
            None,
            None,
            None,
        ),
        total_usage,
    )
    .await
    .map_err(session_failure)
}
