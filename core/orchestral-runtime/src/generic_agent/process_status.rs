//! Share process status checks between delivery verification and crash recovery.
//! Model-visible previews and stdout are never evidence of process state.
use super::*;
use crate::tool_runtime::ProcessObservation;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ProcessStatus {
    Running(u64),
    Exited(i64),
}

impl ProcessStatus {
    pub(super) async fn inspect(
        runtime: &dyn AgentToolRuntime,
        output: &ToolOutput,
    ) -> Option<Self> {
        let result = match output {
            ToolOutput::Inline(value) => ProcessObservation::deserialize(value).ok()?,
            ToolOutput::Artifact(artifact) => runtime.inspect_process_artifact(artifact).await?,
            _ => return None,
        };
        match (result.alive, result.exit_code, result.session_id) {
            (true, None, Some(id)) if id != 0 => Some(Self::Running(id)),
            (false, Some(code), None) => Some(Self::Exited(code)),
            _ => None,
        }
    }
}
