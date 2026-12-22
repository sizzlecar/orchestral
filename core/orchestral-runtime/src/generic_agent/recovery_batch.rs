//! Close an interrupted direct Tool batch from journal evidence only.
//! No executor, approval, or model may run on this path.
use super::*;
use orchestral_core::tool_effect::{ToolEffectKey, ToolEffectPhase};

pub(super) async fn reconcile(
    inner: &GenericInner,
    registration: &GenericAgentRunRegistration,
    round: u64,
    request_id: &ModelRequestId,
    observation: GenericModelObservation,
) -> Result<(), AgentProtocolError> {
    let request = &registration.request;
    let run_id = &request.run.spec.run_id;
    let skills = resolve_recovery_skill_binding(inner, registration)?;
    let definitions = model_definitions_for_run(inner, skills.is_some());
    replay_started_context(inner, request, &definitions, skills.as_deref(), round)
        .await
        .map_err(session_context_recovery_error)?;
    let runtime = &inner
        .tools
        .as_ref()
        .ok_or_else(|| {
            AgentProtocolError::new(
                AgentProtocolErrorCode::Unsupported,
                "missing Tool runtime for batch recovery",
            )
        })?
        .runtime;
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
    for call in &observation.tool_calls {
        let arguments = parse_tool_arguments(&PendingModelToolCall {
            call_id: call.call_id.clone(),
            name: call.name.clone(),
            arguments: call.arguments.clone(),
            extensions: call.extensions.clone(),
            ended: call.ended,
        })
        .map_err(observed_recovery_error)?;
        let key = ToolEffectKey::new(run_id.clone(), ToolCallId::new(call.call_id.as_str()));
        let effect = runtime.inspect_effect(&key).await.map_err(|error| {
            AgentProtocolError::new(AgentProtocolErrorCode::InvalidDigest, error.to_string())
        })?;
        // No effect record also covers rejection before preparation. Never
        // invent a successful result, and never dispatch a missing sibling.
        let outcome = if effect
            .is_none_or(|effect| matches!(effect.phase, ToolEffectPhase::Prepared))
        {
            ToolOutcome::Rejected {
                code: "batch_interrupted".into(),
                message: "Host interrupted before a durable Tool invocation was recorded".into(),
            }
        } else {
            recover_committed_tool_outcome(inner, run_id, call, &arguments).await?
        };
        if let ToolOutcome::UnknownEffect { message } = &outcome {
            unknown.push((call, message.clone()));
        }
        for artifact in retained_artifacts_for_outcome(&outcome) {
            artifacts.insert(artifact.artifact_ref.as_str().to_owned(), artifact);
        }
        let (result, is_error) =
            recovered_model_tool_result(inner, run_id, call, &arguments, outcome)?;
        assistant.content.push(ModelContent::ToolCall {
            call_id: call.call_id.clone(),
            name: call.name.clone(),
            arguments,
            extensions: call.extensions.clone(),
        });
        tool.content.push(ModelContent::ToolResult {
            call_id: call.call_id.clone(),
            result,
            is_error,
        });
    }
    let retained_artifacts: Vec<_> = artifacts.into_values().collect();
    let messages = (assistant, tool);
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
    for (call, message) in unknown {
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
