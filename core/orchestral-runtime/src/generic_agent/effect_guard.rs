//! Session-level retry protection. The Tool runtime's own replay key is
//! deliberately Run-scoped, so a fresh Run cannot rely on that key alone.
use super::*;
use orchestral_core::tool_effect::ToolEffectKey;
use orchestral_core::tool_protocol::ToolIdempotency;

#[derive(Default)]
pub(super) struct UnresolvedEffects {
    calls: Vec<(String, ToolEffectKey)>,
}

impl UnresolvedEffects {
    pub(super) async fn load(
        inner: &GenericInner,
        request: &AgentStartRequest,
    ) -> Result<Self, AgentFailure> {
        let records = inner
            .session_journal
            .load_session(&request.run.spec.session_id)
            .await
            .map_err(session_journal_failure)?;
        let mut calls = Vec::new();
        for record in &records {
            if record.run_id == request.run.spec.run_id {
                continue;
            }
            if let AgentSessionEvent::EffectUncertaintyCommitted {
                tool_name,
                effect_call_id,
                ..
            } = &record.payload
            {
                calls.push((
                    tool_name.clone(),
                    ToolEffectKey::new(record.run_id.clone(), effect_call_id.clone()),
                ));
            }
        }
        if calls.is_empty() {
            return Ok(Self::default());
        }
        // A partial exchange may also contain completed non-idempotent
        // siblings. A blind retry of the entire batch would repeat them.
        let mut siblings = Vec::new();
        for record in &records {
            let AgentSessionEvent::ToolExchangeCommitted {
                assistant, tool, ..
            } = &record.payload
            else {
                continue;
            };
            if !assistant.content.iter().any(|item| matches!(item, ModelContent::ToolCall { call_id, .. }
                if calls.iter().any(|(_, key)| key.run_id == record.run_id && key.call_id.as_str() == call_id.as_str()))) {
                continue;
            }
            for item in &assistant.content {
                if let ModelContent::ToolCall { name, call_id, .. } = item {
                    let key = ToolEffectKey::new(
                        record.run_id.clone(),
                        ToolCallId::new(call_id.as_str()),
                    );
                    let succeeded = tool.content.iter().any(|item| matches!(item,
                        ModelContent::ToolResult { call_id: id, is_error: false, .. } if id == call_id
                    ));
                    if succeeded && !calls.iter().any(|(_, prior)| prior == &key) {
                        siblings.push((name.clone(), key));
                    }
                }
            }
        }
        calls.extend(siblings);
        Ok(Self { calls })
    }

    pub(super) async fn check(
        &self,
        runtime: &dyn AgentToolRuntime,
        name: &str,
        arguments: &serde_json::Value,
    ) -> Result<(), AgentFailure> {
        for (_, key) in self.calls.iter().filter(|(prior, _)| prior == name) {
            let effect = runtime.inspect_effect(key).await.map_err(|error| {
                agent_failure("tool_effect_unavailable", error.to_string(), true)
            })?;
            if let Some(effect) = effect {
                if matches!(
                    effect.prepared.idempotency,
                    ToolIdempotency::Pure | ToolIdempotency::Idempotent
                ) && !matches!(
                    effect.phase,
                    orchestral_core::tool_effect::ToolEffectPhase::UnknownEffect { .. }
                ) {
                    continue;
                }
                if effect.prepared.invocation.arguments != *arguments {
                    continue;
                }
            }
            return Err(agent_failure("tool_effect_unresolved", format!(
                "Refusing to repeat {name} from Run {}, call {}. Inspect the previous effects and reconcile the interrupted operation first.",
                key.run_id, key.call_id), false));
        }
        Ok(())
    }
}
