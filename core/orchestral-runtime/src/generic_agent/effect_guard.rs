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
            .load_checked_session(&request.run.spec.session_id)
            .await
            .map_err(session_journal_failure)?;
        Ok(Self::from_records(&records))
    }

    pub(super) fn from_records(records: &[AgentSessionRecord]) -> Self {
        let mut calls = Vec::new();
        for record in records {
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
            return Self::default();
        }
        // A partial exchange may also contain completed non-idempotent
        // siblings. A blind retry of the entire batch would repeat them.
        let mut siblings = Vec::new();
        for record in records {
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
        Self { calls }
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
                if !same_effect(
                    effect.prepared.invocation.tool_id.as_str(),
                    &effect.prepared.invocation.arguments,
                    arguments,
                ) {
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

/// Only the retry comparison normalizes defaults and ignores observation options.
/// The original invocation remains intact for approval and effect replay.
pub(super) fn same_effect(
    tool_id: &str,
    prior: &serde_json::Value,
    next: &serde_json::Value,
) -> bool {
    use crate::tools::{EXEC_COMMAND_ID, WRITE_STDIN_ID};
    use std::path::Path;

    if tool_id == WRITE_STDIN_ID {
        // A send followed by EOF can have partially completed. A retry
        // must not repeat either action by changing the other argument.
        let Some(id) = prior["session_id"].as_u64() else {
            return prior == next;
        };
        if next["session_id"] != id {
            return false;
        }
        return match (
            crate::tools::session_input(prior),
            crate::tools::session_input(next),
        ) {
            (Ok(None), Ok(None)) => true,
            (Ok(Some(left)), Ok(Some(right))) => {
                (left.close_stdin && right.close_stdin)
                    || (!left.chars.is_empty() && left.chars == right.chars)
            }
            _ => prior == next,
        };
    }
    if tool_id != EXEC_COMMAND_ID {
        return prior == next;
    }
    let identity = |args: &serde_json::Value| {
        let mut args = args.clone();
        if args.get("session").is_some() {
            let Ok(launch) = crate::tools::CommandLaunch::parse(&args) else {
                return args;
            };
            args.as_object_mut().unwrap().remove("session");
            args["tty"] = launch.tty.into();
            args["stdin_open"] = launch.stdin_open.into();
        }
        if let Some(map) = args.as_object_mut() {
            for key in [
                "wait_mode",
                "yield_time_ms",
                "max_output_tokens",
                "check_inputs",
            ] {
                map.remove(key);
            }
            map.remove("justification");
            // Both forms require the same default workspace. Compare only
            // dot components, without resolving links or parent paths.
            if map
                .get("workdir")
                .and_then(|value| value.as_str())
                .is_some_and(|dir| Path::new(dir) == Path::new("."))
            {
                map.remove("workdir");
            }
            map.entry("tty").or_insert(false.into());
            // A PTY supplies its own input. For a pipe the default is closed.
            if map.get("tty") == Some(&serde_json::Value::Bool(true)) {
                map.remove("stdin_open");
            } else {
                map.entry("stdin_open").or_insert(false.into());
            }
            map.entry("sandbox_permissions")
                .or_insert("use_default".into());
        }
        args
    };
    identity(prior) == identity(next)
}

/// A successful exec observation can still refer to a live process. Its
/// session handle cannot cross a Host restart. Inspect durable outcomes in
/// dispatch order, including the window before the exchange was committed.
pub(super) async fn record_lost_processes(
    inner: &GenericInner,
    request: &AgentStartRequest,
) -> Result<(), AgentProtocolError> {
    use super::process_status::ProcessStatus;
    use crate::tools::{EXEC_COMMAND_ID, WRITE_STDIN_ID};
    use orchestral_core::tool_effect::ToolEffectPhase;
    let Some(tools) = &inner.tools else {
        return Ok(());
    };
    let run_id = &request.run.spec.run_id;
    let stored = inner
        .checkpoint_store
        .load_run(run_id)
        .map_err(checkpoint_recovery_error)?
        .ok_or_else(|| {
            AgentProtocolError::new(AgentProtocolErrorCode::RunNotFound, "missing recovered Run")
        })?;
    let mut live = BTreeMap::new();
    for record in &stored.records {
        let GenericCheckpointEvent::ModelAttemptObserved {
            round, observation, ..
        } = &record.payload
        else {
            continue;
        };
        for call in &observation.tool_calls {
            if !matches!(call.name.as_str(), "exec_command" | "write_stdin") {
                continue;
            }
            let key = ToolEffectKey::new(run_id.clone(), ToolCallId::new(call.call_id.as_str()));
            let Some(effect) = tools.runtime.inspect_effect(&key).await.map_err(|error| {
                AgentProtocolError::new(AgentProtocolErrorCode::InvalidDigest, error.to_string())
            })?
            else {
                continue;
            };
            let outcome = match effect.phase {
                ToolEffectPhase::Committed { outcome, .. }
                | ToolEffectPhase::Observed { outcome, .. } => outcome,
                _ => continue,
            };
            let ToolOutcome::Completed { output } = outcome else {
                continue;
            };
            let invocation = effect.prepared.invocation;
            match invocation.tool_id.as_str() {
                EXEC_COMMAND_ID => {
                    match ProcessStatus::inspect(tools.runtime.as_ref(), &output).await {
                        Some(ProcessStatus::Running { id, .. }) => {
                            live.insert(id, (*round, call));
                        }
                        Some(ProcessStatus::Exited(_)) => {}
                        None => {
                            // An unavailable launch result cannot safely be paired
                            // with a later poll using an untrusted preview.
                            append_effect_uncertainty(inner, request, *round, &call.call_id, &call.name,
                                "Host restarted without verifiable command status. Its final effects are unknown. Inspect the workspace before continuing.")
                                .await.map_err(observed_recovery_error)?;
                        }
                    }
                }
                WRITE_STDIN_ID if invocation.arguments.get("action").is_some() => {
                    if let Some(batch) = super::process_status::ProcessBatch::inspect(
                        tools.runtime.as_ref(),
                        &invocation.arguments,
                        &output,
                    )
                    .await
                    {
                        for id in batch.finished.keys() {
                            live.remove(id);
                        }
                    }
                }
                WRITE_STDIN_ID => {
                    let Some(id) = invocation.arguments["session_id"].as_u64() else {
                        continue;
                    };
                    if live.contains_key(&id)
                        && matches!(
                            ProcessStatus::inspect(tools.runtime.as_ref(), &output).await,
                            Some(ProcessStatus::Exited(_))
                        )
                    {
                        live.remove(&id);
                    }
                }
                _ => {}
            }
        }
    }
    for (_, (round, call)) in live {
        append_effect_uncertainty(inner, request, round, &call.call_id, &call.name,
            "Host restarted while the last observation showed a running process. Its session is lost and its final effects are unknown. Inspect the workspace before continuing.")
            .await.map_err(observed_recovery_error)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn exec_effect_compares_effective_stdin() {
        use crate::tools::EXEC_COMMAND_ID;
        let closed = json!({"cmd":"run"});
        let pipe = json!({"cmd":"run","stdin_open":true});
        let tty = json!({"cmd":"run","tty":true});
        for (prior, retry) in [
            (&closed, json!({"cmd":"run","stdin_open":false})),
            (&tty, json!({"cmd":"run","tty":true,"stdin_open":true})),
            (&tty, json!({"cmd":"run","tty":true,"stdin_open":false})),
        ] {
            assert!(same_effect(EXEC_COMMAND_ID, prior, &retry));
            assert!(same_effect(EXEC_COMMAND_ID, &retry, prior));
            assert!(!same_effect("other", prior, &retry));
        }
        assert!(!same_effect(EXEC_COMMAND_ID, &pipe, &closed));
        assert!(!same_effect(EXEC_COMMAND_ID, &pipe, &tty));
        for (kind, expected) in [("tty", &tty), ("pipe", &pipe), ("background", &closed)] {
            let launch = json!({"cmd":"run", "session":{"kind":kind, "return_after_ms":200}});
            assert!(same_effect(EXEC_COMMAND_ID, &launch, expected));
            assert!(same_effect(EXEC_COMMAND_ID, expected, &launch));
            assert_eq!(
                same_effect(EXEC_COMMAND_ID, &launch, &closed),
                kind == "background"
            );
        }
    }

    #[test]
    fn stdin_retry_cannot_repeat_the_same_input_or_close_via_another_form() {
        use crate::tools::WRITE_STDIN_ID;
        let poll = json!({"session_id":3});
        let close = json!({"session_id":3,"close_stdin":true});
        let send = json!({"session_id":3,"chars":"one"});
        let both = json!({"session_id":3,"chars":"one","close_stdin":true});
        for (prior, next) in [
            (
                &poll,
                json!({"session_id":3,"chars":"","close_stdin":false}),
            ),
            (
                &close,
                json!({"session_id":3,"chars":"","close_stdin":true,"wait_mode":"output"}),
            ),
            (
                &send,
                json!({"session_id":3,"chars":"one","close_stdin":false,"yield_time_ms":50}),
            ),
            (&send, both.clone()),
            (&close, both.clone()),
        ] {
            assert!(same_effect(WRITE_STDIN_ID, prior, &next));
            assert!(same_effect(WRITE_STDIN_ID, &next, prior));
        }
        assert!(!same_effect(WRITE_STDIN_ID, &poll, &close));
        assert!(!same_effect(WRITE_STDIN_ID, &poll, &both));
        assert!(!same_effect(WRITE_STDIN_ID, &send, &close));
        assert!(!same_effect(
            WRITE_STDIN_ID,
            &send,
            &json!({"session_id":3,"chars":"two"})
        ));
        assert!(!same_effect(
            WRITE_STDIN_ID,
            &both,
            &json!({"session_id":4,"chars":"one","close_stdin":true})
        ));
    }

    #[test]
    fn exec_retry_recognizes_only_dot_paths_as_the_default_workdir() {
        use crate::tools::EXEC_COMMAND_ID;

        let implicit = json!({"cmd":"run"});
        for dir in [".", "./", "././", ".//."] {
            let explicit = json!({"cmd":"run", "workdir":dir});
            assert!(same_effect(EXEC_COMMAND_ID, &implicit, &explicit), "{dir}");
            assert!(same_effect(EXEC_COMMAND_ID, &explicit, &implicit), "{dir}");
            assert!(!same_effect("other", &implicit, &explicit));
        }
        for dir in [
            "", ". ", "..", "./..", "link/..", "subdir/.", "/.", "/other",
        ] {
            let explicit = json!({"cmd":"run", "workdir":dir});
            assert!(!same_effect(EXEC_COMMAND_ID, &implicit, &explicit), "{dir}");
        }
    }

    #[test]
    fn wait_options_are_not_part_of_an_exec_effect() {
        let original = json!({"cmd":"run", "yield_time_ms":80});
        let retry = json!({"cmd":"run","tty":false,"wait_mode":"output","max_output_tokens":100});
        assert!(same_effect(
            crate::tools::EXEC_COMMAND_ID,
            &original,
            &retry
        ));
        assert!(!same_effect("other", &original, &retry));
        for changed in [
            json!({"cmd":"other"}),
            json!({"cmd":"run","workdir":"another"}),
            json!({"cmd":"run","tty":true}),
        ] {
            assert!(!same_effect(
                crate::tools::EXEC_COMMAND_ID,
                &original,
                &changed
            ));
        }
    }
}
