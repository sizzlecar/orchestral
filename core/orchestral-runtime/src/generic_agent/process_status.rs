//! Share process status checks between delivery verification and crash recovery.
//! Model-visible previews and stdout are never evidence of process state.
use super::*;
use crate::tool_runtime::{ProcessObservation, VerificationCapture};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ProcessStatus {
    Running { id: u64, output_wait: bool },
    Exited(i64),
}

impl ProcessStatus {
    pub(super) async fn inspect(
        runtime: &dyn AgentToolRuntime,
        output: &ToolOutput,
    ) -> Option<Self> {
        Self::observe(runtime, output, None).await
    }

    pub(super) async fn observe(
        runtime: &dyn AgentToolRuntime,
        output: &ToolOutput,
        capture: Option<&mut VerificationCapture>,
    ) -> Option<Self> {
        let result = match output {
            ToolOutput::Inline(value) => {
                if let Some(capture) = capture {
                    capture.observe(value);
                }
                ProcessObservation::deserialize(value).ok()?
            }
            ToolOutput::Artifact(artifact) => match capture {
                Some(capture) => {
                    runtime
                        .inspect_verification_artifact(artifact, capture)
                        .await?
                }
                None => runtime.inspect_process_artifact(artifact).await?,
            },
            _ => return None,
        };
        match (result.alive, result.exit_code, result.session_id) {
            (true, None, Some(id)) if id != 0 => Some(Self::Running {
                id,
                output_wait: result.output_wait_ms.is_some(),
            }),
            (false, Some(code), None) => Some(Self::Exited(code)),
            _ => None,
        }
    }
}
