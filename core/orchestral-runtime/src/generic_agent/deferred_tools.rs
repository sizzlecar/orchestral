//! Model-visible tools that require an earlier exchange. This projection does
//! not grant authority. The guarded runtime still validates each invocation.
use super::*;
use crate::tools::{EXEC_COMMAND_ID, SESSION_ARTIFACT_READ_ID, WRITE_STDIN_ID};
use std::borrow::Cow;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct DeferredTools {
    pub(super) artifact_read: bool,
    pub(super) write_stdin: bool,
}

impl DeferredTools {
    pub(super) fn initial(tools: Option<&GenericTools>) -> Self {
        let Some(tools) = tools else {
            return Self::default();
        };
        let builtin = |name: &str, id: &str| {
            tools.model_definitions.iter().any(|d| d.name == name)
                && matches!(tools.runtime.resolve_tool_id(name), Ok(Some(actual)) if actual.as_str() == id)
        };
        Self {
            artifact_read: builtin("artifact_read", SESSION_ARTIFACT_READ_ID),
            write_stdin: builtin("write_stdin", WRITE_STDIN_ID)
                && builtin("exec_command", EXEC_COMMAND_ID),
        }
    }

    pub(super) fn restore(
        &mut self,
        records: &[AgentSessionRecord],
        run_id: &RunId,
        through: Option<u64>,
    ) {
        for record in records.iter().rev() {
            if *self == Self::default() {
                break;
            }
            if through.is_some_and(|seq| record.session_seq > seq) {
                continue;
            }
            if let AgentSessionEvent::ToolExchangeCommitted {
                assistant,
                tool,
                retained_artifacts,
                ..
            } = &record.payload
            {
                // Artifacts survive a Run. Command sessions are Run-scoped.
                self.artifact_read &= retained_artifacts.is_empty();
                if &record.run_id == run_id {
                    self.observe_commands(assistant, tool);
                }
            }
        }
    }

    // Once exposed, keep the definition stable. Multiple processes may be
    // running. An archived or ambiguous launch might also require follow-up.
    fn observe_commands(&mut self, assistant: &ModelMessage, tool: &ModelMessage) {
        if !self.write_stdin {
            return;
        }
        for part in &assistant.content {
            let ModelContent::ToolCall { name, call_id, .. } = part else {
                continue;
            };
            let possible_session = match name.as_str() {
                "exec_command" => !tool.content.iter().any(|r| {
                    matches!(r,
                        ModelContent::ToolResult { call_id: id, result, is_error: false }
                            if id == call_id && result["exit_code"].as_i64().is_some()
                                && result.get("session_id").is_none()
                                && result.get("alive").is_none_or(|value| value == false)
                                && result["kind"] != "artifact"
                    )
                }),
                WORKFLOW_TOOL_NAME | "write_stdin" => true,
                _ => false,
            };
            if possible_session {
                self.write_stdin = false;
                break;
            }
        }
    }

    pub(super) fn observe(
        &mut self,
        assistant: &ModelMessage,
        tool: &ModelMessage,
        retained_artifacts: &[ArtifactRefWithDigest],
    ) -> bool {
        let before = *self;
        self.artifact_read &= retained_artifacts.is_empty();
        self.observe_commands(assistant, tool);
        *self != before
    }

    pub(super) fn filter(
        self,
        mut defs: Cow<'_, [ModelToolDefinition]>,
    ) -> Cow<'_, [ModelToolDefinition]> {
        if self != Self::default() {
            defs.to_mut().retain(|def| match def.name.as_str() {
                "artifact_read" => !self.artifact_read,
                "write_stdin" => !self.write_stdin,
                _ => true,
            });
        }
        defs
    }
}

pub(super) async fn recovery_tools<'a>(
    inner: &GenericInner,
    request: &AgentStartRequest,
    tools: &'a [ModelToolDefinition],
    restricted: bool,
    through: Option<u64>,
) -> Result<Cow<'a, [ModelToolDefinition]>, SessionContextError> {
    let available = available_tools(inner, tools, restricted);
    let mut deferred = DeferredTools::initial(inner.tools.as_ref());
    if deferred != DeferredTools::default() {
        let records = inner
            .session_journal
            .load_checked_session(&request.run.spec.session_id)
            .await?;
        deferred.restore(&records, &request.run.spec.run_id, through);
    }
    Ok(deferred.filter(available))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_completed_sibling_cannot_hide_an_active_or_uncertain_command() {
        let call = |id: &str| ModelContent::ToolCall {
            call_id: ModelToolCallId::new(id),
            name: "exec_command".to_owned(),
            arguments: json!({"cmd":"check"}),
            extensions: Default::default(),
        };
        let result = |id: &str, result| ModelContent::ToolResult {
            call_id: ModelToolCallId::new(id),
            result,
            is_error: false,
        };
        let assistant = ModelMessage {
            role: ModelRole::Assistant,
            content: vec![call("a"), call("b")],
        };
        for (second, expose) in [
            (json!({"exit_code":7}), false),
            (json!({"alive":true,"session_id":9}), true),
            (json!({"kind":"artifact"}), true),
            (json!({"kind":"artifact","exit_code":0}), true),
            (json!({"alive":"unknown","exit_code":0}), true),
            (json!({"summary":"exit_code=0"}), true),
        ] {
            let mut deferred = DeferredTools {
                write_stdin: true,
                artifact_read: true,
            };
            let tool = ModelMessage {
                role: ModelRole::Tool,
                content: vec![result("b", second), result("a", json!({"exit_code":0}))],
            };
            assert_eq!(deferred.observe(&assistant, &tool, &[]), expose);
            assert_eq!(deferred.write_stdin, !expose);
            assert!(deferred.artifact_read);
            assert!(!deferred.observe(&assistant, &tool, &[]));
        }
    }
}
