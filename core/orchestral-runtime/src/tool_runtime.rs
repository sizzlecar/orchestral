//! Guarded, provider-neutral Tool execution boundary.
//!
//! An executor must opt in to the Host-owned effective policy
//! and cancellation contract by implementing [`GuardedToolExecutor`].

mod artifact_observation;
mod command_batch;
mod read_precondition;
pub(crate) mod test_command;
mod verification_capture;
pub(crate) use artifact_observation::artifact_model_output;
pub use artifact_observation::ArtifactReadObservation;
use command_batch::CommandBatchGate;
use read_precondition::execution_invocation;
pub use read_precondition::{
    CompleteFileRead, FrozenToolObservations, ModelToolObservations, ObservedFileRead,
};
pub use verification_capture::VerificationCapture;

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex as StdMutex, RwLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::StreamExt;
use orchestral_core::agent_protocol::wire::{
    ArtifactRef, ArtifactRefWithDigest, Digest, RunId, ToolActivityEvidence,
};
use orchestral_core::io::{BlobId, BlobIoError, BlobStore, BlobWriteRequest};
use orchestral_core::spi::{HookRegistry, RuntimeHookContext, RuntimeHookEventEnvelope, SpiMeta};
use orchestral_core::tool_effect::{
    replay_tool_effect, InMemoryToolEffectJournalStore, PreparedToolEffect, ToolArgumentResolution,
    ToolAuthorizationEvidence, ToolEffectAttemptId, ToolEffectError, ToolEffectEvent,
    ToolEffectEventDraft, ToolEffectEventId, ToolEffectJournalStore, ToolEffectKey,
    ToolEffectPhase, ToolEffectProjection, ToolObservationStatus, ToolPolicyStart,
};
use orchestral_core::tool_protocol::{
    ApprovalBinding, ApprovalCapability, ApprovalCapabilityStore, ApprovalPolicy,
    CapabilityRequest, CapabilitySelector, EffectScope, EffectiveToolPolicy, HostApprovalVerifier,
    HostToolPolicy, ModelToolSchema, RunToolGrant, ToolArtifact, ToolCallId, ToolConcurrency,
    ToolDescriptor, ToolId, ToolIdempotency, ToolInvocation, ToolOperationPlan, ToolOperationRisk,
    ToolOutcome, ToolOutput, ToolProtocolError, ToolProtocolErrorCode, VerifiedApprovalCapability,
};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

/// Host-issued, operation-bound authority consumed by one executor dispatch.
///
/// Automatic policy and interactive approval produce the same executor-facing
/// object. Executors therefore consume granted authority instead of inferring
/// it from configuration or from the presence of a user prompt.
#[derive(Debug, Clone)]
pub struct CapabilityLease {
    operation_digest: Digest,
    granted: CapabilityRequest,
    approval: Option<VerifiedApprovalCapability>,
}

impl CapabilityLease {
    fn policy(operation: &ToolOperationPlan) -> Result<Self, ToolProtocolError> {
        Ok(Self {
            operation_digest: operation.digest()?,
            granted: operation.required_capabilities.clone(),
            approval: None,
        })
    }

    fn approved(
        operation: &ToolOperationPlan,
        approval: VerifiedApprovalCapability,
    ) -> Result<Self, ToolProtocolError> {
        Ok(Self {
            operation_digest: operation.digest()?,
            granted: operation.required_capabilities.clone(),
            approval: Some(approval),
        })
    }

    pub fn operation_digest(&self) -> &Digest {
        &self.operation_digest
    }

    pub fn granted(&self) -> &CapabilityRequest {
        &self.granted
    }

    pub fn was_approved(&self) -> bool {
        self.approval.is_some()
    }

    pub fn approval(&self) -> Option<&VerifiedApprovalCapability> {
        self.approval.as_ref()
    }

    /// Revalidates the non-serializable lease at the final executor boundary.
    /// This keeps a cloned lease from being reused with a different
    /// invocation, operation, or effective Host policy by an adapter.
    pub fn validate_for(
        &self,
        invocation: &ToolInvocation,
        operation: &ToolOperationPlan,
        effective_policy: &EffectiveToolPolicy,
    ) -> Result<(), ToolProtocolError> {
        let operation_digest = operation.digest()?;
        if self.operation_digest != operation_digest
            || self.granted != operation.required_capabilities
        {
            return Err(ToolProtocolError::new(
                ToolProtocolErrorCode::CapabilityBindingMismatch,
                "capability lease does not match the dispatched Tool operation",
            ));
        }
        if let Some(approval) = &self.approval {
            let binding = approval.binding();
            if binding.run_id != invocation.run_id
                || binding.call_id != invocation.call_id
                || binding.tool_id != invocation.tool_id
                || binding.args_digest != invocation.args_digest()?
                || binding.operation_digest != operation_digest
                || binding.requested_capabilities != self.granted
                || binding.policy_digest != effective_policy.digest()?
            {
                return Err(ToolProtocolError::new(
                    ToolProtocolErrorCode::CapabilityBindingMismatch,
                    "approved capability lease does not match the executor dispatch",
                ));
            }
        }
        Ok(())
    }
}

/// The only context passed to a production Tool executor.
///
/// Policy and cancellation are Host-derived. `approval` is a non-serializable
/// proof produced by the Host verifier, never a model-provided boolean.
#[derive(Debug, Clone)]
pub struct GuardedToolExecution {
    pub invocation: ToolInvocation,
    /// Host-inspected, invocation-specific operation. Executors must stay
    /// within this plan as well as the effective authority ceiling.
    pub operation: ToolOperationPlan,
    pub effective_policy: EffectiveToolPolicy,
    pub lease: CapabilityLease,
    pub cancellation: CancellationToken,
    /// Run lifetime signal. Unlike dispatch cancellation, a Tool timeout does
    /// not cancel this token or release other Run-owned resources.
    pub run_cancellation: CancellationToken,
    /// Cooperative request to return an observation at a safe point. This is
    /// not cancellation and must never stop or replay an external effect.
    pub yield_requested: CancellationToken,
    /// Absolute Host deadline for this dispatch, including executor setup.
    pub deadline: Option<tokio::time::Instant>,
}

/// Explicit opt-in SPI for implementations that enforce Host Tool policy.
#[async_trait]
pub trait GuardedToolExecutor: Send + Sync {
    /// Recheck a failed observation's prerequisite without opening the
    /// resource or performing the operation. Only called for an authorized,
    /// routine read. True permits normal dispatch, never substitutes for it.
    fn failed_read_changed(
        &self,
        _invocation: &ToolInvocation,
        _policy: &EffectiveToolPolicy,
        _failure_code: &str,
    ) -> bool {
        false
    }

    /// Whether this executor enforces workspace read-only isolation for this
    /// specific foreground process. At most one such process can accompany
    /// independent reads. This is not authority to bypass a concurrency gate.
    fn isolated_workspace_inspection(
        &self,
        _invocation: &ToolInvocation,
        _plan: &ToolOperationPlan,
    ) -> bool {
        false
    }

    /// Opt in to explicitly concurrent, closed-input sandbox commands.
    /// The runtime must still authorize each operation before dispatch.
    fn supports_command_batch(&self) -> bool {
        false
    }

    /// Pure cross-field validation after checking the full execution schema.
    /// Use only deterministic argument rules shared with the planner. No
    /// policy decisions, filesystem lookups or effects may happen here.
    fn validate_batch_arguments(
        &self,
        _arguments: &serde_json::Value,
    ) -> Result<(), ToolProtocolError> {
        Ok(())
    }

    /// Optional input aliases accepted for direct calls and replay but omitted
    /// from the model's tool list. The original descriptor validates every call.
    fn hidden_model_arguments(&self) -> &'static [&'static str] {
        &[]
    }

    /// Deterministic model view of this producer's own successful output.
    /// The canonical output remains in the Effect Journal. A complete file
    /// read must retain its original content bytes in this view.
    fn project_model_output(
        &self,
        _invocation: &ToolInvocation,
        output: &serde_json::Value,
    ) -> serde_json::Value {
        output.clone()
    }

    /// Optional deterministic preview of a validated output that will be stored
    /// as an artifact. This is model guidance only, never verification evidence.
    /// Version changes together with the producer's model output contract.
    fn artifact_summary(&self, _output: &serde_json::Value, _max_chars: usize) -> Option<String> {
        None
    }

    /// Optional tighter inline byte budget when the Host supports paged
    /// artifacts. This cannot raise the Host limit or bypass schema validation.
    /// Version changes with the producer's model output contract.
    fn inline_output_budget(&self, _invocation: &ToolInvocation) -> Option<std::num::NonZeroU64> {
        None
    }

    /// Version the model view separately from execution and output schemas.
    fn model_output_contract(&self) -> serde_json::Value {
        serde_json::json!({ "contract": "orchestral.model-output/identity/v1" })
    }

    /// Declares a complete read from this executor's own validated result
    /// contract. Other executors' JSON fields are never guessed as evidence.
    fn complete_file_read(
        &self,
        _invocation: &ToolInvocation,
        _output: &serde_json::Value,
    ) -> Option<CompleteFileRead> {
        None
    }

    /// Declares Artifact bytes retained in this executor's model view. Opt-in
    /// readers must version this behavior in their planning contract. The
    /// runtime verifies committed visible pages and the original result digest
    /// before recognizing a complete read; matching JSON field names alone is
    /// never evidence.
    fn artifact_read_observation(
        &self,
        _invocation: &ToolInvocation,
        _output: &serde_json::Value,
    ) -> Option<ArtifactReadObservation> {
        None
    }

    fn requires_observed_arguments(&self, _invocation: &ToolInvocation) -> bool {
        false
    }

    /// Resolve omitted arguments from committed observations already shown to
    /// the model. The runtime journals this result before issuing authority.
    fn resolve_arguments(
        &self,
        _invocation: &ToolInvocation,
        _reads: &[ObservedFileRead],
    ) -> Result<Option<ToolArgumentResolution>, ToolOutcome> {
        Ok(None)
    }

    /// Stable identity of the pre-execution planner implemented by this Tool.
    /// It becomes part of the runtime execution contract used by recovery.
    fn planning_contract(&self) -> serde_json::Value {
        serde_json::json!({
            "contract": "orchestral.tool-operation-planner/static-envelope/v1"
        })
    }

    /// Inspects one invocation without producing an externally observable
    /// effect. The default is conservative: it requests the Tool's entire
    /// registered effect envelope. Built-ins should narrow this plan whenever
    /// their arguments provide stronger information.
    fn plan_operation(
        &self,
        invocation: &ToolInvocation,
        descriptor: &ToolDescriptor,
        _effective_policy: &EffectiveToolPolicy,
    ) -> Result<ToolOperationPlan, ToolOutcome> {
        let mut required_capabilities =
            CapabilityRequest::from_effects(descriptor.effect_scopes.clone());
        // A generic executor cannot claim an enforceable target boundary for
        // open-world network access. It must request the wider capability and
        // let Host policy decide; silently omitting Network would bypass the
        // approval control plane.
        if required_capabilities.requires(EffectScope::Network) {
            required_capabilities
                .insert_resource(EffectScope::Network, CapabilitySelector::Unrestricted);
        }
        Ok(ToolOperationPlan {
            required_capabilities,
            risk: ToolOperationRisk::Routine,
            session_approval_scope: None,
            summary: sanitize_approval_summary(
                &self.approval_summary(invocation),
                &invocation.tool_id,
            ),
        })
    }

    /// Host-owned, human-facing description for an approval prompt. It is not
    /// authority: the signed [`ApprovalBinding`] remains the exact operation.
    /// Implementations should redact credential-bearing fields.
    fn approval_summary(&self, invocation: &ToolInvocation) -> String {
        let args_digest = invocation
            .args_digest()
            .map(|digest| digest.to_string())
            .unwrap_or_else(|_| "invalid-arguments".to_owned());
        format!(
            "Invoke Tool {} with arguments {}",
            invocation.tool_id.as_str(),
            args_digest
        )
    }

    /// Projects bounded, presentation-safe evidence for Agent clients.
    ///
    /// The Tool adapter owns this projection because it understands its own
    /// argument and result contracts. Generic Agent loops and UIs must not
    /// reverse-engineer arbitrary Tool JSON or dispatch on Tool names.
    fn activity_evidence(
        &self,
        _invocation: &ToolInvocation,
        _outcome: Option<&ToolOutcome>,
    ) -> Vec<ToolActivityEvidence> {
        Vec::new()
    }

    async fn execute(&self, execution: GuardedToolExecution) -> ToolOutcome;
}

/// Host decision for one already-inspected Tool operation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ToolPermissionDecision {
    Allow,
    RequireApproval,
    Deny { code: String, message: String },
}

/// Policy SPI kept separate from Tool planning and capability issuance.
/// Implementations decide; only the Host approval broker can issue an exact
/// capability for a reviewed operation.
pub trait ToolPermissionPolicy: Send + Sync {
    fn contract_digest(&self) -> Digest;

    /// Whether a read may be checked before its siblings, then checked again
    /// if the batch must fall back to serial dispatch. Keep stateful decisions
    /// (e.g. one-shot grants or counters) on the serial path.
    fn allows_read_preflight(&self) -> bool {
        false
    }

    /// Opt in to preflighting independent sandbox commands, including
    /// workspace writes. A fallback may ask for the decision again.
    fn allows_command_preflight(&self) -> bool {
        false
    }

    /// Whether this Host policy explicitly authorizes leaving the default OS
    /// sandbox without an interactive user prompt (for example Full Access).
    fn allows_unapproved_host_execution(&self) -> bool {
        false
    }

    fn decide(
        &self,
        descriptor: &ToolDescriptor,
        operation: &ToolOperationPlan,
        effective_policy: &EffectiveToolPolicy,
    ) -> ToolPermissionDecision;
}

/// Compatibility policy used by SDK-created runtimes: the composed static
/// approval bound remains authoritative.
#[derive(Debug, Default)]
pub struct DescriptorPermissionPolicy;

impl ToolPermissionPolicy for DescriptorPermissionPolicy {
    fn allows_read_preflight(&self) -> bool {
        true
    }

    fn contract_digest(&self) -> Digest {
        Digest::sha256("orchestral.permission-policy/descriptor/v1")
    }

    fn decide(
        &self,
        _descriptor: &ToolDescriptor,
        _operation: &ToolOperationPlan,
        effective_policy: &EffectiveToolPolicy,
    ) -> ToolPermissionDecision {
        match effective_policy.bounds().approval {
            ApprovalPolicy::NotRequired => ToolPermissionDecision::Allow,
            ApprovalPolicy::Required => ToolPermissionDecision::RequireApproval,
            ApprovalPolicy::Deny => ToolPermissionDecision::Deny {
                code: "approval_policy_denied".to_owned(),
                message: "effective Host policy denies this Tool operation".to_owned(),
            },
            _ => ToolPermissionDecision::Deny {
                code: "approval_policy_unknown".to_owned(),
                message: "effective Host policy contains an unsupported approval mode".to_owned(),
            },
        }
    }
}

/// Default interactive workspace policy used by the CLI.
///
/// Routine operations asserted by Host-owned planners and non-destructive
/// workspace mutation stay inside the configured sandbox and run
/// automatically. Destructive or ambiguous open-world operations, secrets,
/// and any Tool that statically requires approval still route to the reviewer.
#[derive(Debug, Default)]
pub struct WorkspacePermissionPolicy;

impl WorkspacePermissionPolicy {
    pub fn for_preset(
        preset: orchestral_core::config::PermissionPreset,
    ) -> Arc<dyn ToolPermissionPolicy> {
        match preset {
            orchestral_core::config::PermissionPreset::Auto => Arc::new(Self),
            orchestral_core::config::PermissionPreset::ReadOnly => {
                Arc::new(ReadOnlyPermissionPolicy)
            }
            orchestral_core::config::PermissionPreset::FullAccess => {
                Arc::new(FullAccessPermissionPolicy)
            }
        }
    }
}

/// Interactive read-only policy: inspections and strictly read-only sandboxed
/// commands run automatically; workspace file mutations, non-read-only commands,
/// network access, and Host escalation require explicit user approval.
#[derive(Debug, Default)]
pub struct ReadOnlyPermissionPolicy;

impl ToolPermissionPolicy for ReadOnlyPermissionPolicy {
    fn allows_read_preflight(&self) -> bool {
        true
    }

    fn contract_digest(&self) -> Digest {
        Digest::sha256("orchestral.permission-policy/read-only/v1")
    }

    fn decide(
        &self,
        _descriptor: &ToolDescriptor,
        operation: &ToolOperationPlan,
        effective_policy: &EffectiveToolPolicy,
    ) -> ToolPermissionDecision {
        let bounds = effective_policy.bounds();
        if bounds.approval == ApprovalPolicy::Deny {
            return ToolPermissionDecision::Deny {
                code: "approval_policy_denied".to_owned(),
                message: "effective Host policy denies this Tool operation".to_owned(),
            };
        }
        let mutates_workspace_files = operation
            .required_capabilities
            .requires(EffectScope::FilesystemWrite)
            && !operation
                .required_capabilities
                .requires(EffectScope::Process);
        if bounds.approval == ApprovalPolicy::Required
            || operation.risk != ToolOperationRisk::Routine
            || mutates_workspace_files
            || operation.required_capabilities.effects.iter().any(|scope| {
                matches!(
                    scope,
                    EffectScope::SecretRead
                        | EffectScope::HostExecution
                        | EffectScope::Network
                        | EffectScope::ExternalSideEffect
                )
            })
            || (!bounds.sandbox.required
                && operation.required_capabilities.effects.iter().any(|scope| {
                    matches!(scope, EffectScope::Process | EffectScope::FilesystemWrite)
                }))
        {
            ToolPermissionDecision::RequireApproval
        } else {
            ToolPermissionDecision::Allow
        }
    }
}

/// Full-access policy: operations within the Host ceiling run without
/// interactive approval prompts.
#[derive(Debug, Default)]
pub struct FullAccessPermissionPolicy;

impl ToolPermissionPolicy for FullAccessPermissionPolicy {
    fn allows_read_preflight(&self) -> bool {
        true
    }

    fn contract_digest(&self) -> Digest {
        Digest::sha256("orchestral.permission-policy/full-access/v1")
    }

    fn allows_unapproved_host_execution(&self) -> bool {
        true
    }

    fn decide(
        &self,
        _descriptor: &ToolDescriptor,
        _operation: &ToolOperationPlan,
        effective_policy: &EffectiveToolPolicy,
    ) -> ToolPermissionDecision {
        match effective_policy.bounds().approval {
            ApprovalPolicy::NotRequired => ToolPermissionDecision::Allow,
            ApprovalPolicy::Required => ToolPermissionDecision::RequireApproval,
            ApprovalPolicy::Deny => ToolPermissionDecision::Deny {
                code: "approval_policy_denied".to_owned(),
                message: "effective Host policy denies this Tool operation".to_owned(),
            },
            _ => ToolPermissionDecision::Deny {
                code: "approval_policy_unknown".to_owned(),
                message: "effective Host policy contains an unsupported approval mode".to_owned(),
            },
        }
    }
}

impl ToolPermissionPolicy for WorkspacePermissionPolicy {
    fn allows_command_preflight(&self) -> bool {
        true
    }

    fn allows_read_preflight(&self) -> bool {
        true
    }

    fn contract_digest(&self) -> Digest {
        Digest::sha256("orchestral.permission-policy/workspace/v2")
    }

    fn decide(
        &self,
        _descriptor: &ToolDescriptor,
        operation: &ToolOperationPlan,
        effective_policy: &EffectiveToolPolicy,
    ) -> ToolPermissionDecision {
        let bounds = effective_policy.bounds();
        if bounds.approval == ApprovalPolicy::Deny {
            return ToolPermissionDecision::Deny {
                code: "approval_policy_denied".to_owned(),
                message: "effective Host policy denies this Tool operation".to_owned(),
            };
        }
        if bounds.approval == ApprovalPolicy::Required
            || !matches!(
                operation.risk,
                ToolOperationRisk::Routine | ToolOperationRisk::Elevated
            )
            || operation
                .required_capabilities
                .effects
                .iter()
                .any(|scope| matches!(scope, EffectScope::SecretRead | EffectScope::HostExecution))
            || (operation.risk != ToolOperationRisk::Routine
                && operation.required_capabilities.effects.iter().any(|scope| {
                    matches!(
                        scope,
                        EffectScope::Network | EffectScope::ExternalSideEffect
                    )
                }))
            || (!bounds.sandbox.required
                && operation.required_capabilities.effects.iter().any(|scope| {
                    matches!(scope, EffectScope::Process | EffectScope::FilesystemWrite)
                }))
        {
            ToolPermissionDecision::RequireApproval
        } else {
            ToolPermissionDecision::Allow
        }
    }
}

/// The pluggable policy may only tighten the statically composed Host bound.
/// `Required` and `Deny` are ceilings, never suggestions that an application
/// policy can relax.
fn constrain_permission_decision(
    permission_policy: &dyn ToolPermissionPolicy,
    effective_policy: &EffectiveToolPolicy,
    operation: &ToolOperationPlan,
    proposed: ToolPermissionDecision,
) -> ToolPermissionDecision {
    // Leaving the configured OS sandbox is never an automatic policy path
    // unless the Host explicitly selected the full-access permission policy.
    let proposed = if operation
        .required_capabilities
        .requires(EffectScope::HostExecution)
        && !permission_policy.allows_unapproved_host_execution()
    {
        match proposed {
            ToolPermissionDecision::Deny { code, message } => {
                ToolPermissionDecision::Deny { code, message }
            }
            ToolPermissionDecision::Allow | ToolPermissionDecision::RequireApproval => {
                ToolPermissionDecision::RequireApproval
            }
        }
    } else {
        proposed
    };
    match effective_policy.bounds().approval {
        ApprovalPolicy::Deny => ToolPermissionDecision::Deny {
            code: "approval_policy_denied".to_owned(),
            message: "effective Host policy denies this Tool operation".to_owned(),
        },
        ApprovalPolicy::Required => match proposed {
            ToolPermissionDecision::Deny { code, message } => {
                ToolPermissionDecision::Deny { code, message }
            }
            ToolPermissionDecision::Allow | ToolPermissionDecision::RequireApproval => {
                ToolPermissionDecision::RequireApproval
            }
        },
        ApprovalPolicy::NotRequired => proposed,
        _ => ToolPermissionDecision::Deny {
            code: "approval_policy_unknown".to_owned(),
            message: "effective Host policy contains an unsupported approval mode".to_owned(),
        },
    }
}

/// Produces the durable identity of one normalized permission decision.
///
/// Journal builders and recovery adapters use the same function so a change
/// from reviewed to automatic execution (or the reverse) is detected before
/// an executor can run.
pub fn tool_permission_decision_digest(
    policy: &dyn ToolPermissionPolicy,
    decision: &ToolPermissionDecision,
) -> Result<Digest, ToolProtocolError> {
    let decision = match decision {
        ToolPermissionDecision::Allow => serde_json::json!({ "kind": "allow" }),
        ToolPermissionDecision::RequireApproval => {
            serde_json::json!({ "kind": "require_approval" })
        }
        ToolPermissionDecision::Deny { code, message } => serde_json::json!({
            "kind": "deny",
            "code": code,
            "message": message,
        }),
    };
    let binding = serde_json::json!({
        "contract": "orchestral.tool-permission-decision/v1",
        "policy_contract_digest": policy.contract_digest(),
        "decision": decision,
    });
    let bytes = serde_jcs::to_vec(&binding).map_err(|error| {
        ToolProtocolError::new(
            ToolProtocolErrorCode::InvalidInvocation,
            format!("canonicalize Tool permission decision failed: {error}"),
        )
    })?;
    Ok(Digest::sha256(bytes))
}

/// Process metadata from a guarded command result. Stream contents are never
/// interpreted as status, even if the model-visible result was truncated.
#[derive(Debug, serde::Deserialize)]
pub struct ProcessObservation {
    pub alive: bool,
    pub exit_code: Option<i64>,
    pub session_id: Option<u64>,
}

/// Object-safe surface consumed by an Agent loop. Concrete approval stores and
/// reference-monitor state stay behind this Host-owned boundary.
#[async_trait]
pub trait AgentToolRuntime: Send + Sync {
    /// Has a precondition for a previously failed read demonstrably changed?
    /// No effects, content access or interactive approvals are allowed here.
    async fn failed_read_changed(
        &self,
        _invocation: ToolInvocation,
        _grant: &RunToolGrant,
        _failure_code: &str,
    ) -> bool {
        false
    }

    /// Plan an independent read without dispatching it. Dropping an unpolled
    /// future must have no effect. Only automatically authorized reads qualify.
    /// Implementations that cannot guarantee this stay serial.
    async fn prepare_parallel_read<'a>(
        &'a self,
        _invocation: ToolInvocation,
        _grant: &RunToolGrant,
        _cancellation: CancellationToken,
        _yield_requested: CancellationToken,
    ) -> Option<futures_util::future::BoxFuture<'a, GuardedToolResult>> {
        None
    }

    /// Preflight a complete group of explicitly independent commands.
    /// Decline without effects if any member requires serial handling.
    /// The unpolled future is inert and returns one result per call, in order.
    async fn prepare_command_batch<'a>(
        &'a self,
        _invocations: Vec<ToolInvocation>,
        _grant: &RunToolGrant,
        _cancellation: CancellationToken,
        _yield_requested: CancellationToken,
    ) -> Option<futures_util::future::BoxFuture<'a, Vec<GuardedToolResult>>> {
        None
    }

    /// True only for Host-attested observation tools that cannot launch a
    /// process, access a network or credentials, or mutate external state.
    /// After an approval denial, unknown implementations fail closed.
    fn observation_only(&self, _model_name: &str) -> bool {
        false
    }

    /// Read only process metadata from an integrity-checked spilled result.
    /// Runtimes without an artifact store cannot attest to such a result.
    async fn inspect_process_artifact(
        &self,
        _artifact: &ToolArtifact,
    ) -> Option<ProcessObservation> {
        None
    }

    /// Observe the required command from its committed artifact. A custom
    /// runtime providing only status cannot attest to a complete test report.
    async fn inspect_verification_artifact(
        &self,
        artifact: &ToolArtifact,
        capture: &mut VerificationCapture,
    ) -> Option<ProcessObservation> {
        capture.unavailable();
        self.inspect_process_artifact(artifact).await
    }

    fn project_model_output(
        &self,
        _invocation: &ToolInvocation,
        output: &serde_json::Value,
    ) -> Result<serde_json::Value, ToolRuntimeError> {
        Ok(output.clone())
    }

    /// Whether the batch must verify prior model-visible reads before dispatch.
    /// Custom runtimes retain full verification unless they explicitly opt out.
    fn requires_model_observations(&self, _invocation: &ToolInvocation) -> bool {
        true
    }

    async fn freeze_model_observations(
        &self,
        _run_id: &RunId,
        _observations: &ModelToolObservations,
        _pending_calls: &[ToolCallId],
    ) -> Result<FrozenToolObservations, ToolOutcome> {
        Ok(FrozenToolObservations::default())
    }

    /// Stable identity of the Host-side execution contract used to decide
    /// whether a private Agent checkpoint may continue after restart.
    ///
    /// Implementations must cover authority ceilings, registered Tool
    /// descriptors, and other durable policy that can change whether an
    /// invocation is accepted or how its result is represented. Credentials,
    /// live ledgers, and other ephemeral state must not enter this digest.
    fn execution_contract_digest(&self) -> Result<Digest, ToolRuntimeError>;

    fn model_tool_schemas(&self) -> Result<Vec<ModelToolSchema>, ToolRuntimeError>;

    fn resolve_tool_id(&self, model_name: &str) -> Result<Option<ToolId>, ToolRuntimeError>;

    /// Return a deterministic rejection from the execution schema before a
    /// batch can dispatch effects. Do not read external state or authorize a
    /// call. Custom runtimes without a pure check keep invocation-time checks.
    fn batch_argument_error(
        &self,
        _tool_id: &ToolId,
        _arguments: &serde_json::Value,
    ) -> Result<Option<ToolProtocolError>, ToolRuntimeError> {
        Ok(None)
    }

    fn activity_evidence(
        &self,
        invocation: &ToolInvocation,
        outcome: Option<&ToolOutcome>,
    ) -> Result<Vec<ToolActivityEvidence>, ToolRuntimeError>;

    /// Reads one durable effect projection without changing its phase.
    /// Workflow recovery uses this to reject an entire replay before any new
    /// sibling Tool is dispatched when one prior invocation is unresolved.
    async fn inspect_effect(
        &self,
        key: &ToolEffectKey,
    ) -> Result<Option<ToolEffectProjection>, ToolOutcomeRecoveryError>;

    /// Recovers an already-started invocation from the durable Effect Journal
    /// without ever calling its executor or creating a fresh effect record.
    /// `Ok(None)` means no durable outcome exists. Callers must establish
    /// exclusive recovery ownership before using this operation.
    async fn recover_outcome(
        &self,
        invocation: ToolInvocation,
        run_grant: RunToolGrant,
    ) -> Result<Option<ToolOutcome>, ToolOutcomeRecoveryError>;

    async fn invoke(
        &self,
        invocation: ToolInvocation,
        run_grant: RunToolGrant,
        approval: Option<ApprovalCapability>,
        run_cancellation: CancellationToken,
    ) -> GuardedToolResult;

    /// Invoke with a Host signal for cooperative waits. Implementations that
    /// do not support yielding retain their normal execution semantics.
    async fn invoke_with_yield(
        &self,
        invocation: ToolInvocation,
        run_grant: RunToolGrant,
        approval: Option<ApprovalCapability>,
        run_cancellation: CancellationToken,
        _yield_requested: CancellationToken,
    ) -> GuardedToolResult {
        self.invoke(invocation, run_grant, approval, run_cancellation)
            .await
    }

    /// Uses only observations from the Host's already-dispatched model request.
    /// Runtimes without observation resolution preserve their existing path.
    async fn invoke_with_observations(
        &self,
        invocation: ToolInvocation,
        run_grant: RunToolGrant,
        approval: Option<ApprovalCapability>,
        run_cancellation: CancellationToken,
        yield_requested: CancellationToken,
        _observations: &FrozenToolObservations,
    ) -> GuardedToolResult {
        self.invoke_with_yield(
            invocation,
            run_grant,
            approval,
            run_cancellation,
            yield_requested,
        )
        .await
    }
}

/// Structured result returned to the Agent loop.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum GuardedToolResult {
    /// No executor was called. The Host may issue a capability for this exact
    /// binding and retry the same `(run_id, call_id)`.
    ApprovalRequired {
        binding: ApprovalBinding,
        summary: String,
    },
    /// Semantic Tool result. `cached=true` means this call joined or replayed
    /// an invocation that another caller already executed.
    Outcome { outcome: ToolOutcome, cached: bool },
}

/// Structured failure from replay-only Tool outcome recovery. This is kept
/// separate from a semantic [`ToolOutcome`] so callers cannot confuse a
/// recovery-contract violation with a result produced by the Tool.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("Tool outcome recovery failed ({code}): {message}")]
pub struct ToolOutcomeRecoveryError {
    pub code: String,
    pub message: String,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ToolRuntimeError {
    #[error("invalid Host Tool policy: {0}")]
    InvalidHostPolicy(#[source] ToolProtocolError),
    #[error("invalid Tool descriptor: {0}")]
    InvalidDescriptor(#[source] ToolProtocolError),
    #[error("tool id is already registered: {0}")]
    DuplicateToolId(ToolId),
    #[error("model tool name is already registered: {0}")]
    DuplicateModelName(String),
    #[error("Tool is not registered: {0}")]
    UnknownTool(ToolId),
    #[error("Tool Runtime execution contract cannot be encoded: {0}")]
    InvalidExecutionContract(String),
    #[error("Tool activity evidence is invalid: {0}")]
    InvalidActivityEvidence(String),
    #[error("Tool Runtime state is unavailable")]
    StateUnavailable,
}

/// Host-owned Artifact service used by the Tool Runtime for large results.
///
/// The byte ceiling is independent from `max_output_bytes`: the latter is the
/// maximum inline context payload, while this is the hard storage ceiling.
#[derive(Clone)]
pub struct ToolArtifactStore {
    store: Arc<dyn BlobStore>,
    max_artifact_bytes: u64,
    summary_max_chars: usize,
    inline_output_limit: Option<std::num::NonZeroU64>,
    tool_inline_limits: BTreeMap<ToolId, std::num::NonZeroU64>,
    hooks: Option<Arc<HookRegistry>>,
}

impl ToolArtifactStore {
    pub fn new(
        store: Arc<dyn BlobStore>,
        max_artifact_bytes: u64,
        summary_max_chars: usize,
    ) -> Result<Self, ToolArtifactError> {
        if max_artifact_bytes == 0 || summary_max_chars == 0 {
            return Err(ToolArtifactError::InvalidConfig(
                "artifact byte and summary limits must be positive".to_owned(),
            ));
        }
        Ok(Self {
            store,
            max_artifact_bytes,
            summary_max_chars,
            inline_output_limit: None,
            tool_inline_limits: BTreeMap::new(),
            hooks: None,
        })
    }

    /// Spill validated results above this model-inline ceiling without reducing
    /// executor collection limits or the durable Artifact storage ceiling.
    pub fn with_inline_output_limit(mut self, max_bytes: std::num::NonZeroU64) -> Self {
        self.inline_output_limit = Some(max_bytes);
        self
    }

    /// Override the default model-inline allowance for one registered tool.
    /// The effective policy and the executor's tighter budget still apply.
    pub fn with_tool_inline_output_limit(
        mut self,
        tool: ToolId,
        max_bytes: std::num::NonZeroU64,
    ) -> Self {
        self.tool_inline_limits.insert(tool, max_bytes);
        self
    }

    /// Default serialized inline result size, when configured by the Host.
    pub fn inline_output_limit(&self) -> Option<u64> {
        self.inline_output_limit.map(std::num::NonZeroU64::get)
    }

    /// Host allowance for the registered identity, before policy restrictions.
    pub fn inline_output_limit_for(&self, tool: &ToolId) -> Option<u64> {
        self.tool_inline_limits
            .get(tool)
            .copied()
            .or(self.inline_output_limit)
            .map(std::num::NonZeroU64::get)
    }

    /// Attaches the Host runtime hook registry to artifact lifecycle events.
    /// The registry's failure policy controls whether a hook rejection is
    /// observational (`FailOpen`) or aborts the artifact operation
    /// (`FailClosed`).
    pub fn with_hooks(mut self, hooks: Arc<HookRegistry>) -> Self {
        self.hooks = Some(hooks);
        self
    }

    pub fn max_artifact_bytes(&self) -> u64 {
        self.max_artifact_bytes
    }

    /// Resolves and verifies an immutable Artifact reference. A store cannot
    /// make corrupt or substituted bytes valid merely by returning metadata.
    pub async fn resolve(&self, artifact: &ToolArtifact) -> Result<Vec<u8>, ToolArtifactError> {
        artifact
            .validate()
            .map_err(|error| ToolArtifactError::Integrity(error.message))?;
        if artifact.byte_size > self.max_artifact_bytes {
            return Err(ToolArtifactError::LimitExceeded {
                observed: artifact.byte_size,
                maximum: self.max_artifact_bytes,
            });
        }
        let blob_id = BlobId::new(artifact.artifact.artifact_ref.as_str());
        let mut read = self.store.read(&blob_id).await?;
        if read.meta.id != blob_id
            || read.meta.byte_size != artifact.byte_size
            || read.meta.mime_type.as_deref() != Some(artifact.media_type.as_str())
        {
            return Err(ToolArtifactError::Integrity(
                "artifact metadata does not match its durable reference".to_owned(),
            ));
        }
        if let Some(checksum) = &read.meta.checksum_sha256 {
            if checksum != artifact.artifact.digest.as_str() {
                return Err(ToolArtifactError::Integrity(
                    "artifact store checksum does not match its durable digest".to_owned(),
                ));
            }
        }
        let mut bytes = Vec::with_capacity(usize::try_from(artifact.byte_size).unwrap_or(0));
        while let Some(chunk) = read.body.next().await {
            let chunk = chunk?;
            let next_size = bytes.len().saturating_add(chunk.len()) as u64;
            if next_size > artifact.byte_size || next_size > self.max_artifact_bytes {
                return Err(ToolArtifactError::Integrity(
                    "artifact body exceeded its declared size".to_owned(),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() as u64 != artifact.byte_size
            || Digest::sha256(&bytes) != artifact.artifact.digest
        {
            return Err(ToolArtifactError::Integrity(
                "artifact bytes do not match their declared size and digest".to_owned(),
            ));
        }
        Ok(bytes)
    }

    async fn spill(
        &self,
        invocation: &ToolInvocation,
        bytes: Vec<u8>,
        summary: String,
        inline_max_bytes: u64,
        cancellation: &CancellationToken,
    ) -> Result<ToolArtifact, ToolArtifactError> {
        let byte_size = bytes.len() as u64;
        let digest = Digest::sha256(&bytes);
        let lifecycle_payload = serde_json::json!({
            "protocol": "orchestral/tool-artifact/v1",
            "run_id": invocation.run_id.as_str(),
            "call_id": invocation.call_id.as_str(),
            "tool_id": invocation.tool_id.as_str(),
            "media_type": "application/json",
            "byte_size": byte_size,
            "digest": digest.as_str(),
        });
        if let Err(error) = self
            .dispatch_artifact_hook("artifact.put", invocation, lifecycle_payload.clone())
            .await
        {
            return Err(self
                .report_artifact_failure(invocation, lifecycle_payload, error)
                .await);
        }

        let result = if byte_size > self.max_artifact_bytes {
            Err(ToolArtifactError::LimitExceeded {
                observed: byte_size,
                maximum: self.max_artifact_bytes,
            })
        } else if cancellation.is_cancelled() {
            Err(ToolArtifactError::Cancelled)
        } else {
            self.write_artifact(invocation, bytes, byte_size, digest, summary, cancellation)
                .await
        };
        let result = result.and_then(|mut artifact| {
            if self.inline_output_limit_for(&invocation.tool_id).is_some() {
                artifact_observation::fit_artifact_summary(&mut artifact, inline_max_bytes)?;
            }
            Ok(artifact)
        });
        match result {
            Ok(artifact) => {
                let mut payload = lifecycle_payload;
                payload["artifact_ref"] =
                    serde_json::Value::String(artifact.artifact.artifact_ref.to_string());
                if let Err(error) = self
                    .dispatch_artifact_hook("artifact.commit", invocation, payload.clone())
                    .await
                {
                    return Err(self
                        .report_artifact_failure(invocation, payload, error)
                        .await);
                }
                Ok(artifact)
            }
            Err(error) => Err(self
                .report_artifact_failure(invocation, lifecycle_payload, error)
                .await),
        }
    }

    async fn report_artifact_failure(
        &self,
        invocation: &ToolInvocation,
        mut payload: serde_json::Value,
        error: ToolArtifactError,
    ) -> ToolArtifactError {
        payload["error"] = serde_json::Value::String(error.to_string());
        match self
            .dispatch_artifact_hook("artifact.fail", invocation, payload)
            .await
        {
            Ok(()) => error,
            Err(fail_error) => ToolArtifactError::HookRejected {
                event_type: "artifact.fail".to_owned(),
                message: format!("{fail_error}; original error: {error}"),
            },
        }
    }

    async fn write_artifact(
        &self,
        invocation: &ToolInvocation,
        bytes: Vec<u8>,
        byte_size: u64,
        digest: Digest,
        summary: String,
        cancellation: &CancellationToken,
    ) -> Result<ToolArtifact, ToolArtifactError> {
        let body = Box::pin(futures_util::stream::once(
            async move { Ok(Bytes::from(bytes)) },
        ));
        let request = BlobWriteRequest::new(body)
            .with_file_name(Some(format!(
                "tool-{}-{}.json",
                invocation.run_id.as_str(),
                invocation.call_id.as_str()
            )))
            .with_mime_type(Some("application/json".to_owned()))
            .with_metadata(serde_json::json!({
                "protocol": "orchestral/tool-artifact/v1",
                "run_id": invocation.run_id.as_str(),
                "call_id": invocation.call_id.as_str(),
                "tool_id": invocation.tool_id.as_str(),
                "sha256": digest.as_str(),
            }));
        let write = self.store.write(request);
        tokio::pin!(write);
        let meta = tokio::select! {
            _ = cancellation.cancelled() => return Err(ToolArtifactError::Cancelled),
            result = &mut write => result?,
        };
        if meta.id.as_str().trim().is_empty()
            || meta.byte_size != byte_size
            || meta.mime_type.as_deref() != Some("application/json")
            || meta
                .checksum_sha256
                .as_ref()
                .is_some_and(|checksum| checksum != digest.as_str())
        {
            return Err(ToolArtifactError::Integrity(
                "artifact store returned metadata inconsistent with the written bytes".to_owned(),
            ));
        }
        let artifact = ToolArtifact {
            artifact: ArtifactRefWithDigest {
                artifact_ref: ArtifactRef::new(meta.id.as_str()),
                digest,
            },
            media_type: "application/json".to_owned(),
            byte_size,
            summary,
        };
        artifact
            .validate()
            .map_err(|error| ToolArtifactError::Integrity(error.message))?;
        Ok(artifact)
    }

    async fn dispatch_artifact_hook(
        &self,
        event_type: &str,
        invocation: &ToolInvocation,
        payload: serde_json::Value,
    ) -> Result<(), ToolArtifactError> {
        let Some(hooks) = &self.hooks else {
            return Ok(());
        };
        let event = RuntimeHookEventEnvelope {
            meta: SpiMeta::runtime_defaults(env!("CARGO_PKG_VERSION")),
            event_type: event_type.to_owned(),
            event_version: "1.0.0".to_owned(),
            occurred_at_unix_ms: chrono::Utc::now().timestamp_millis(),
            payload,
            extensions: serde_json::Map::new(),
        };
        let context = RuntimeHookContext {
            session_id: None,
            run_id: Some(invocation.run_id.clone()),
            workflow_id: None,
            step_id: None,
            tool_name: Some(invocation.tool_id.to_string()),
            message: None,
            metadata: serde_json::json!({
                "run_id": invocation.run_id.as_str(),
                "call_id": invocation.call_id.as_str(),
            }),
            extensions: serde_json::Map::new(),
        };
        hooks
            .dispatch_checked(&event, &context)
            .await
            .map_err(|error| ToolArtifactError::HookRejected {
                event_type: event_type.to_owned(),
                message: error.to_string(),
            })
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ToolArtifactError {
    #[error("invalid Tool Artifact configuration: {0}")]
    InvalidConfig(String),
    #[error("artifact size {observed} exceeds the Host ceiling {maximum}")]
    LimitExceeded { observed: u64, maximum: u64 },
    #[error("artifact storage failed: {0}")]
    Store(#[from] BlobIoError),
    #[error("artifact integrity check failed: {0}")]
    Integrity(String),
    #[error("artifact persistence was cancelled")]
    Cancelled,
    #[error("artifact lifecycle hook rejected {event_type}: {message}")]
    HookRejected { event_type: String, message: String },
}

struct RegisteredTool {
    descriptor: ToolDescriptor,
    hidden_arguments: &'static [&'static str],
    executor: Arc<dyn GuardedToolExecutor>,
    global_gate: Arc<AsyncMutex<()>>,
}

impl RegisteredTool {
    fn advertised_schema(&self, command_preflight: bool) -> ModelToolSchema {
        let mut schema = self.descriptor.model_schema().clone();
        if self.descriptor.tool_id.as_str() == crate::tools::EXEC_COMMAND_ID
            && (!command_preflight
                || !self.executor.supports_command_batch()
                || self.descriptor.concurrency != ToolConcurrency::PerRunBatch
                || self.descriptor.restriction.bounds.approval != ApprovalPolicy::NotRequired)
        {
            crate::tools::CommandLaunch::hide_parallel(&mut schema);
        }
        for &name in self.hidden_arguments {
            let required = schema
                .input_schema
                .get("required")
                .and_then(|v| v.as_array());
            if required.is_some_and(|fields| fields.iter().any(|field| field == name)) {
                continue;
            }
            if let Some(properties) = schema
                .input_schema
                .get_mut("properties")
                .and_then(|v| v.as_object_mut())
            {
                properties.remove(name);
            }
        }
        schema
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct InvocationIdentity {
    tool_id: ToolId,
    args_digest: Digest,
    operation_digest: Digest,
    permission_digest: Digest,
    policy_digest: Digest,
    descriptor_digest: Digest,
    argument_resolution_digest: Option<Digest>,
}

struct InvocationEntry {
    identity: InvocationIdentity,
    state: AsyncMutex<InvocationState>,
    changed: Notify,
}

enum InvocationState {
    Ready,
    Running,
    Completed(ToolOutcome),
}

enum DurableInvocationStart {
    Execute { lease: Box<CapabilityLease> },
    Replay { outcome: ToolOutcome },
}

struct DispatchPlan {
    registered: Arc<RegisteredTool>,
    invocation: ToolInvocation,
    resolved_invocation: ToolInvocation,
    identity: InvocationIdentity,
    planned: PlannedInvocation,
}

struct PlannedInvocation {
    operation: ToolOperationPlan,
    effective_policy: EffectiveToolPolicy,
    permission: ToolPermissionDecision,
    permission_digest: Digest,
    approval_binding: ApprovalBinding,
    argument_resolution: Option<ToolArgumentResolution>,
}

type InvocationKey = (RunId, ToolCallId);
type PerRunGateKey = (ToolId, RunId);

/// In-process Host reference monitor and execution gate.
///
/// The policy ceiling, registry, call ledger, and approval verifier are all
/// Host-owned. Callers can grant less authority per Run but cannot replace the
/// ceiling or a registered descriptor.
pub struct GuardedToolRuntime<S> {
    host_ceiling: HostToolPolicy,
    permission_policy: Arc<dyn ToolPermissionPolicy>,
    approval_verifier: HostApprovalVerifier<S>,
    effect_journal: Arc<dyn ToolEffectJournalStore>,
    artifact_store: Option<ToolArtifactStore>,
    registry: RwLock<BTreeMap<ToolId, Arc<RegisteredTool>>>,
    invocations: StdMutex<BTreeMap<InvocationKey, Arc<InvocationEntry>>>,
    per_run_gates: StdMutex<BTreeMap<PerRunGateKey, Weak<AsyncMutex<()>>>>,
}

impl<S: ApprovalCapabilityStore> GuardedToolRuntime<S> {
    pub fn new(
        host_ceiling: HostToolPolicy,
        approval_verifier: HostApprovalVerifier<S>,
    ) -> Result<Self, ToolRuntimeError> {
        Self::new_with_effect_journal(
            host_ceiling,
            approval_verifier,
            Arc::new(InMemoryToolEffectJournalStore::default()),
        )
    }

    pub fn new_with_effect_journal(
        host_ceiling: HostToolPolicy,
        approval_verifier: HostApprovalVerifier<S>,
        effect_journal: Arc<dyn ToolEffectJournalStore>,
    ) -> Result<Self, ToolRuntimeError> {
        Self::new_with_services(host_ceiling, approval_verifier, effect_journal, None)
    }

    pub fn new_with_effect_journal_and_artifacts(
        host_ceiling: HostToolPolicy,
        approval_verifier: HostApprovalVerifier<S>,
        effect_journal: Arc<dyn ToolEffectJournalStore>,
        artifact_store: ToolArtifactStore,
    ) -> Result<Self, ToolRuntimeError> {
        Self::new_with_services(
            host_ceiling,
            approval_verifier,
            effect_journal,
            Some(artifact_store),
        )
    }

    fn new_with_services(
        host_ceiling: HostToolPolicy,
        approval_verifier: HostApprovalVerifier<S>,
        effect_journal: Arc<dyn ToolEffectJournalStore>,
        artifact_store: Option<ToolArtifactStore>,
    ) -> Result<Self, ToolRuntimeError> {
        host_ceiling
            .bounds
            .validate()
            .map_err(ToolRuntimeError::InvalidHostPolicy)?;
        Ok(Self {
            host_ceiling,
            permission_policy: Arc::new(DescriptorPermissionPolicy),
            approval_verifier,
            effect_journal,
            artifact_store,
            registry: RwLock::new(BTreeMap::new()),
            invocations: StdMutex::new(BTreeMap::new()),
            per_run_gates: StdMutex::new(BTreeMap::new()),
        })
    }

    /// Replaces the immutable invocation permission policy before the runtime
    /// is shared or registered with an Agent composition root.
    pub fn with_permission_policy(mut self, policy: Arc<dyn ToolPermissionPolicy>) -> Self {
        self.permission_policy = policy;
        self
    }

    /// Registers an immutable descriptor and policy-aware executor.
    pub fn register(
        &self,
        descriptor: ToolDescriptor,
        executor: Arc<dyn GuardedToolExecutor>,
    ) -> Result<(), ToolRuntimeError> {
        descriptor
            .validate()
            .map_err(ToolRuntimeError::InvalidDescriptor)?;
        let hidden_arguments = executor.hidden_model_arguments();
        let mut registry = self
            .registry
            .write()
            .map_err(|_| ToolRuntimeError::StateUnavailable)?;
        if registry.contains_key(&descriptor.tool_id) {
            return Err(ToolRuntimeError::DuplicateToolId(
                descriptor.tool_id.clone(),
            ));
        }
        if registry.values().any(|registered| {
            registered.descriptor.model_schema.name == descriptor.model_schema.name
        }) {
            return Err(ToolRuntimeError::DuplicateModelName(
                descriptor.model_schema.name.clone(),
            ));
        }
        registry.insert(
            descriptor.tool_id.clone(),
            Arc::new(RegisteredTool {
                descriptor,
                hidden_arguments,
                executor,
                global_gate: Arc::new(AsyncMutex::new(())),
            }),
        );
        Ok(())
    }

    /// Digests only the declared execution boundary. Executor pointers,
    /// approval signing material, and mutable invocation state are
    /// intentionally excluded.
    pub fn execution_contract_digest(&self) -> Result<Digest, ToolRuntimeError> {
        let registry = self
            .registry
            .read()
            .map_err(|_| ToolRuntimeError::StateUnavailable)?;
        let registrations = registry
            .values()
            .map(|registered| {
                let mut contract = serde_json::json!({
                    "descriptor": &registered.descriptor,
                    "planning_contract": registered.executor.planning_contract(),
                    "model_output_contract": registered.executor.model_output_contract(),
                });
                if !registered.hidden_arguments.is_empty() {
                    contract["hidden_model_arguments"] =
                        serde_json::json!(registered.hidden_arguments);
                }
                contract
            })
            .collect::<Vec<_>>();
        let artifact_contract = self.artifact_store.as_ref().map(|store| {
            let mut contract = serde_json::json!({
                "max_artifact_bytes": store.max_artifact_bytes,
                "summary_max_chars": store.summary_max_chars,
                "hooks_enabled": store.hooks.is_some(),
            });
            if let Some(limit) = store.inline_output_limit() {
                contract["inline_output_limit"] = serde_json::json!(limit);
            }
            if !store.tool_inline_limits.is_empty() {
                contract["tool_inline_limits"] = serde_json::json!(&store.tool_inline_limits);
            }
            contract
        });
        let contract = serde_json::json!({
            "contract": "orchestral.guarded-tool-runtime/v1",
            "host_ceiling": &self.host_ceiling,
            "permission_policy": self.permission_policy.contract_digest(),
            "registered_tools": registrations,
            "artifact_store": artifact_contract,
        });
        let bytes = serde_jcs::to_vec(&contract)
            .map_err(|error| ToolRuntimeError::InvalidExecutionContract(error.to_string()))?;
        Ok(Digest::sha256(bytes))
    }

    pub fn project_model_output(
        &self,
        invocation: &ToolInvocation,
        output: &serde_json::Value,
    ) -> Result<serde_json::Value, ToolRuntimeError> {
        let producer = self
            .registered_tool(&invocation.tool_id)?
            .ok_or_else(|| ToolRuntimeError::UnknownTool(invocation.tool_id.clone()))?;
        Ok(producer.executor.project_model_output(invocation, output))
    }

    /// Projects only the model-facing schema. Host policy, effect declarations,
    /// approval state, and executor details cannot enter this return type.
    pub fn model_tool_schemas(&self) -> Result<Vec<ModelToolSchema>, ToolRuntimeError> {
        let command_preflight = self.permission_policy.allows_command_preflight();
        let registry = self
            .registry
            .read()
            .map_err(|_| ToolRuntimeError::StateUnavailable)?;
        Ok(registry
            .values()
            .map(|registered| registered.advertised_schema(command_preflight))
            .collect())
    }

    pub fn resolve_tool_id(&self, model_name: &str) -> Result<Option<ToolId>, ToolRuntimeError> {
        let registry = self
            .registry
            .read()
            .map_err(|_| ToolRuntimeError::StateUnavailable)?;
        Ok(registry
            .values()
            .find(|registered| registered.descriptor.model_schema.name == model_name)
            .map(|registered| registered.descriptor.tool_id.clone()))
    }

    pub fn activity_evidence(
        &self,
        invocation: &ToolInvocation,
        outcome: Option<&ToolOutcome>,
    ) -> Result<Vec<ToolActivityEvidence>, ToolRuntimeError> {
        invocation
            .validate()
            .map_err(|error| ToolRuntimeError::InvalidActivityEvidence(error.message))?;
        let Some(registered) = self.registered_tool(&invocation.tool_id)? else {
            return Ok(Vec::new());
        };
        registered
            .descriptor
            .model_schema
            .validate_arguments(&invocation.arguments)
            .map_err(|error| ToolRuntimeError::InvalidActivityEvidence(error.message))?;
        let evidence = registered.executor.activity_evidence(invocation, outcome);
        if evidence.len() > 16 {
            return Err(ToolRuntimeError::InvalidActivityEvidence(
                "a Tool adapter emitted more than sixteen evidence items".to_owned(),
            ));
        }
        for item in &evidence {
            item.validate_integrity()
                .map_err(|error| ToolRuntimeError::InvalidActivityEvidence(error.message))?;
        }
        Ok(evidence)
    }

    /// Replays only durable Tool state. This path can close an Observed result
    /// or classify an orphaned Invoked effect as unknown, but it never creates
    /// Prepared/Invoked records and never enters an executor.
    pub async fn recover_outcome(
        &self,
        invocation: ToolInvocation,
        run_grant: RunToolGrant,
    ) -> Result<Option<ToolOutcome>, ToolOutcomeRecoveryError> {
        if let Err(error) = invocation.validate() {
            return Err(tool_outcome_recovery_error(
                "invalid_invocation",
                error.message,
            ));
        }
        let registered = match self.registered_tool(&invocation.tool_id) {
            Ok(Some(registered)) => registered,
            Ok(None) => {
                return Err(tool_outcome_recovery_error(
                    "tool_not_found",
                    format!("tool is not registered: {}", invocation.tool_id),
                ))
            }
            Err(error) => {
                return Err(tool_outcome_recovery_error(
                    "runtime_unavailable",
                    error.to_string(),
                ))
            }
        };
        if let Err(error) = registered
            .descriptor
            .model_schema
            .validate_arguments(&invocation.arguments)
        {
            return Err(tool_outcome_recovery_error(
                "input_schema_violation",
                error.message,
            ));
        }
        // Recovery never creates a missing preparation. In particular an
        // omitted precondition needs no new read when no durable effect exists.
        let recovery_key =
            ToolEffectKey::new(invocation.run_id.clone(), invocation.call_id.clone());
        if self
            .effect_journal
            .load_effect(&recovery_key)
            .await
            .map_err(effect_journal_recovery_error)?
            .is_empty()
        {
            return Ok(None);
        }
        let effective_policy = EffectiveToolPolicy::resolve(
            &self.host_ceiling,
            &run_grant,
            &registered.descriptor.restriction,
        )
        .map_err(|error| tool_outcome_recovery_error("invalid_effective_policy", error.message))?;
        let argument_resolution = self
            .resolve_invocation_arguments(
                &invocation,
                &registered,
                &FrozenToolObservations::default(),
            )
            .await
            .map_err(|outcome| {
                tool_outcome_recovery_error(
                    "operation_planning_failed",
                    format!("Tool argument resolution failed: {outcome:?}"),
                )
            })?;
        let resolved_invocation = execution_invocation(&invocation, argument_resolution.as_ref());
        let operation = registered
            .executor
            .plan_operation(
                &resolved_invocation,
                &registered.descriptor,
                &effective_policy,
            )
            .map_err(|outcome| {
                tool_outcome_recovery_error(
                    "operation_planning_failed",
                    format!("Tool operation planning failed: {outcome:?}"),
                )
            })?;
        operation
            .validate_envelope(&registered.descriptor.effect_scopes)
            .map_err(|error| {
                tool_outcome_recovery_error("invalid_operation_plan", error.message)
            })?;
        if !effective_policy.authorizes_request(&operation.required_capabilities) {
            return Err(tool_outcome_recovery_error(
                "policy_denied",
                "tool effects are outside the effective Host policy",
            ));
        }
        let permission = constrain_permission_decision(
            self.permission_policy.as_ref(),
            &effective_policy,
            &operation,
            self.permission_policy
                .decide(&registered.descriptor, &operation, &effective_policy),
        );
        let permission_digest =
            tool_permission_decision_digest(self.permission_policy.as_ref(), &permission).map_err(
                |error| tool_outcome_recovery_error("invalid_permission_decision", error.message),
            )?;
        let prepared = PreparedToolEffect {
            invocation: invocation.clone(),
            argument_resolution: argument_resolution.map(Box::new),
            args_digest: invocation.args_digest().map_err(|error| {
                tool_outcome_recovery_error("invalid_invocation", error.message)
            })?,
            operation_digest: operation.digest().map_err(|error| {
                tool_outcome_recovery_error("invalid_operation_plan", error.message)
            })?,
            permission_digest,
            policy_digest: effective_policy.digest().map_err(|error| {
                tool_outcome_recovery_error("invalid_effective_policy", error.message)
            })?,
            descriptor_digest: registered.descriptor.digest().map_err(|error| {
                tool_outcome_recovery_error("invalid_descriptor", error.message)
            })?,
            idempotency: registered.descriptor.idempotency,
            effect_scopes: operation.required_capabilities.effects.clone(),
        };
        let key = prepared.key();

        for _ in 0..4 {
            let records = self
                .effect_journal
                .load_effect(&key)
                .await
                .map_err(effect_journal_recovery_error)?;
            let Some(projection) =
                replay_tool_effect(&key, &records).map_err(effect_journal_recovery_error)?
            else {
                return Ok(None);
            };
            if projection.prepared != prepared {
                return Err(tool_outcome_recovery_error(
                    "call_identity_conflict",
                    "durable Tool effect identity differs for the same run_id/call_id",
                ));
            }
            match projection.phase {
                ToolEffectPhase::Prepared => return Ok(None),
                ToolEffectPhase::Observed { outcome, .. } => {
                    let outcome_digest = outcome.digest().map_err(|error| {
                        tool_outcome_recovery_error("invalid_tool_outcome", error.message)
                    })?;
                    match self
                        .effect_journal
                        .append(
                            projection.last_effect_seq,
                            ToolEffectEventDraft {
                                event_id: effect_event_id(&key, "committed"),
                                key: key.clone(),
                                payload: ToolEffectEvent::Committed { outcome_digest },
                            },
                        )
                        .await
                    {
                        Ok(_) | Err(ToolEffectError::SequenceConflict { .. }) => continue,
                        Err(error) => return Err(effect_journal_recovery_error(error)),
                    }
                }
                ToolEffectPhase::Committed { outcome, .. } => return Ok(Some(outcome)),
                ToolEffectPhase::Invoked { .. } => {
                    let reason = "durable invocation has no observation after runtime recovery";
                    match self
                        .effect_journal
                        .append(
                            projection.last_effect_seq,
                            ToolEffectEventDraft {
                                event_id: effect_event_id(&key, "unknown"),
                                key: key.clone(),
                                payload: ToolEffectEvent::EffectUnknown {
                                    reason: reason.to_owned(),
                                },
                            },
                        )
                        .await
                    {
                        Ok(_) | Err(ToolEffectError::SequenceConflict { .. }) => continue,
                        Err(error) => return Err(effect_journal_recovery_error(error)),
                    }
                }
                ToolEffectPhase::UnknownEffect { reason, .. } => {
                    return Ok(Some(unknown_effect(reason)))
                }
            }
        }
        Err(tool_outcome_recovery_error(
            "effect_journal_contention",
            "Tool effect journal did not converge during recovery",
        ))
    }

    /// Executes the fixed guarded pipeline:
    ///
    /// invocation/input schema → effective policy → operation planning →
    /// permission decision/approval → concurrency gate/executor → output
    /// schema and output limit.
    pub async fn invoke(
        &self,
        invocation: ToolInvocation,
        run_grant: RunToolGrant,
        approval: Option<ApprovalCapability>,
        run_cancellation: CancellationToken,
    ) -> GuardedToolResult {
        self.invoke_with_yield(
            invocation,
            run_grant,
            approval,
            run_cancellation,
            CancellationToken::new(),
        )
        .await
    }

    /// Runs the same guarded, journaled invocation while allowing an executor
    /// to yield an observation when new Host input arrives.
    pub async fn invoke_with_yield(
        &self,
        invocation: ToolInvocation,
        run_grant: RunToolGrant,
        approval: Option<ApprovalCapability>,
        run_cancellation: CancellationToken,
        yield_requested: CancellationToken,
    ) -> GuardedToolResult {
        self.invoke_with_observations(
            invocation,
            run_grant,
            approval,
            run_cancellation,
            yield_requested,
            &FrozenToolObservations::default(),
        )
        .await
    }

    pub async fn invoke_with_observations(
        &self,
        invocation: ToolInvocation,
        run_grant: RunToolGrant,
        approval: Option<ApprovalCapability>,
        run_cancellation: CancellationToken,
        yield_requested: CancellationToken,
        observations: &FrozenToolObservations,
    ) -> GuardedToolResult {
        let plan = match self
            .plan_dispatch(invocation, &run_grant, observations)
            .await
        {
            Ok(plan) => plan,
            Err(result) => return result,
        };
        self.dispatch(plan, approval, run_cancellation, yield_requested, None)
            .await
    }

    async fn plan_independent_read(
        &self,
        invocation: ToolInvocation,
        grant: &RunToolGrant,
        allow_isolated_process: bool,
    ) -> Option<DispatchPlan>
    where
        S: 'static,
    {
        if !self.permission_policy.allows_read_preflight() {
            return None;
        }
        let tool = self.registered_tool(&invocation.tool_id).ok()??;
        let descriptor = &tool.descriptor;
        let read = descriptor.concurrency == ToolConcurrency::ParallelSafe
            && self.observation_only(&descriptor.model_schema.name);
        if (!read
            && (!allow_isolated_process
                || !descriptor.effect_scopes.contains(&EffectScope::Process)))
            || tool.executor.requires_observed_arguments(&invocation)
        {
            return None;
        }
        let dispatch = self
            .plan_dispatch(invocation, grant, &FrozenToolObservations::default())
            .await
            .ok()?;
        let plan = &dispatch.planned;
        if plan.permission != ToolPermissionDecision::Allow
            || plan.operation.risk != ToolOperationRisk::Routine
            || plan.argument_resolution.is_some()
            || (!read
                && !tool
                    .executor
                    .isolated_workspace_inspection(&dispatch.resolved_invocation, &plan.operation))
        {
            return None;
        }
        Some(dispatch)
    }

    async fn plan_dispatch(
        &self,
        invocation: ToolInvocation,
        run_grant: &RunToolGrant,
        observations: &FrozenToolObservations,
    ) -> Result<DispatchPlan, GuardedToolResult> {
        if let Err(error) = invocation.validate() {
            return Err(rejected("invalid_invocation", error.message));
        }
        let registered = match self.registered_tool(&invocation.tool_id) {
            Ok(Some(registered)) => registered,
            Ok(None) => {
                return Err(rejected(
                    "tool_not_found",
                    format!("tool is not registered: {}", invocation.tool_id),
                ))
            }
            Err(error) => return Err(rejected("runtime_unavailable", error.to_string())),
        };
        if let Err(error) = registered
            .descriptor
            .model_schema
            .validate_arguments(&invocation.arguments)
        {
            return Err(rejected("input_schema_violation", error.message));
        }

        let effective_policy = match EffectiveToolPolicy::resolve(
            &self.host_ceiling,
            run_grant,
            &registered.descriptor.restriction,
        ) {
            Ok(policy) => policy,
            Err(error) => return Err(rejected("invalid_effective_policy", error.message)),
        };
        let argument_resolution = match self
            .resolve_invocation_arguments(&invocation, &registered, observations)
            .await
        {
            Ok(resolution) => resolution,
            Err(outcome) => {
                return Err(GuardedToolResult::Outcome {
                    outcome,
                    cached: false,
                })
            }
        };
        let resolved_invocation = execution_invocation(&invocation, argument_resolution.as_ref());
        let operation = match registered.executor.plan_operation(
            &resolved_invocation,
            &registered.descriptor,
            &effective_policy,
        ) {
            Ok(operation) => operation,
            Err(outcome) => {
                return Err(GuardedToolResult::Outcome {
                    outcome,
                    cached: false,
                })
            }
        };
        if let Err(error) = operation.validate_envelope(&registered.descriptor.effect_scopes) {
            return Err(rejected("invalid_operation_plan", error.message));
        }
        if !effective_policy.authorizes_request(&operation.required_capabilities) {
            return Err(rejected(
                "policy_denied",
                "tool effects are outside the effective Host policy",
            ));
        }
        let permission = constrain_permission_decision(
            self.permission_policy.as_ref(),
            &effective_policy,
            &operation,
            self.permission_policy
                .decide(&registered.descriptor, &operation, &effective_policy),
        );
        if let ToolPermissionDecision::Deny { code, message } = &permission {
            return Err(rejected(code.clone(), message.clone()));
        }
        let permission_digest =
            match tool_permission_decision_digest(self.permission_policy.as_ref(), &permission) {
                Ok(digest) => digest,
                Err(error) => return Err(rejected("invalid_permission_decision", error.message)),
            };
        let approval_binding = match ApprovalBinding::for_operation(
            &resolved_invocation,
            &operation,
            &effective_policy,
            permission_digest.clone(),
        ) {
            Ok(binding) => binding,
            Err(error) => return Err(rejected("policy_denied", error.message)),
        };
        let identity = match invocation_identity(
            &invocation,
            &operation,
            &effective_policy,
            &permission_digest,
            &registered.descriptor,
            argument_resolution.as_ref(),
        ) {
            Ok(identity) => identity,
            Err(error) => return Err(rejected("invalid_invocation", error.message)),
        };
        let planned = PlannedInvocation {
            operation,
            effective_policy,
            permission,
            permission_digest,
            approval_binding,
            argument_resolution,
        };
        Ok(DispatchPlan {
            registered,
            invocation,
            resolved_invocation,
            identity,
            planned,
        })
    }

    async fn dispatch(
        &self,
        plan: DispatchPlan,
        approval: Option<ApprovalCapability>,
        run_cancellation: CancellationToken,
        yield_requested: CancellationToken,
        batch: Option<&CommandBatchGate>,
    ) -> GuardedToolResult {
        let DispatchPlan {
            registered,
            invocation,
            resolved_invocation,
            identity,
            planned,
        } = plan;
        let effect_key = ToolEffectKey::new(invocation.run_id.clone(), invocation.call_id.clone());
        let entry = match self.invocation_entry(&invocation, identity) {
            Ok(entry) => entry,
            Err(result) => return *result,
        };

        let lease = loop {
            // Register the waiter before observing the state to avoid a missed
            // notification between unlocking and awaiting.
            let changed = entry.changed.notified();
            let mut state = entry.state.lock().await;
            match &*state {
                InvocationState::Completed(outcome) => {
                    return GuardedToolResult::Outcome {
                        outcome: outcome.clone(),
                        cached: true,
                    };
                }
                InvocationState::Running => {
                    drop(state);
                    changed.await;
                }
                InvocationState::Ready => {
                    match self
                        .prepare_durable_invocation(
                            &registered,
                            &invocation,
                            &planned,
                            approval.as_ref(),
                            &run_cancellation,
                        )
                        .await
                    {
                        Ok(DurableInvocationStart::Execute { lease }) => {
                            *state = InvocationState::Running;
                            break *lease;
                        }
                        Ok(DurableInvocationStart::Replay { outcome }) => {
                            *state = InvocationState::Completed(outcome.clone());
                            drop(state);
                            entry.changed.notify_waiters();
                            return GuardedToolResult::Outcome {
                                outcome,
                                cached: true,
                            };
                        }
                        Err(result) => return result,
                    }
                }
            }
        };

        let execution_cancellation = run_cancellation.child_token();
        let PlannedInvocation {
            operation,
            effective_policy,
            ..
        } = planned;
        let outcome = match self
            .concurrency_gate(&registered, &invocation, &execution_cancellation, batch)
            .await
        {
            Ok(_) if execution_cancellation.is_cancelled() => ToolOutcome::Cancelled,
            Ok(gate_guard) => {
                let _gate_guard = gate_guard;
                let deadline = effective_policy
                    .bounds()
                    .max_timeout_ms
                    .map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
                self.execute(
                    registered,
                    GuardedToolExecution {
                        invocation: resolved_invocation,
                        operation,
                        effective_policy,
                        lease,
                        cancellation: execution_cancellation,
                        run_cancellation,
                        yield_requested,
                        deadline,
                    },
                )
                .await
            }
            Err(outcome) => outcome,
        };

        let outcome = self.commit_durable_outcome(&effect_key, outcome).await;
        let mut state = entry.state.lock().await;
        *state = InvocationState::Completed(outcome.clone());
        drop(state);
        entry.changed.notify_waiters();
        GuardedToolResult::Outcome {
            outcome,
            cached: false,
        }
    }

    /// Loads a durable Tool effect without closing `Observed` or classifying
    /// `Invoked`. This is deliberately read-only so a workflow can perform a
    /// global recovery preflight before it dispatches any new work.
    pub async fn inspect_effect(
        &self,
        key: &ToolEffectKey,
    ) -> Result<Option<ToolEffectProjection>, ToolOutcomeRecoveryError> {
        key.validate().map_err(effect_journal_recovery_error)?;
        let records = self
            .effect_journal
            .load_effect(key)
            .await
            .map_err(effect_journal_recovery_error)?;
        replay_tool_effect(key, &records).map_err(effect_journal_recovery_error)
    }

    async fn prepare_durable_invocation(
        &self,
        registered: &Arc<RegisteredTool>,
        invocation: &ToolInvocation,
        planned: &PlannedInvocation,
        approval: Option<&ApprovalCapability>,
        run_cancellation: &CancellationToken,
    ) -> Result<DurableInvocationStart, GuardedToolResult> {
        let PlannedInvocation {
            operation,
            effective_policy,
            permission,
            permission_digest,
            approval_binding,
            argument_resolution,
        } = planned;
        let prepared = PreparedToolEffect {
            invocation: invocation.clone(),
            argument_resolution: argument_resolution.clone().map(Box::new),
            args_digest: invocation
                .args_digest()
                .map_err(|error| rejected("invalid_invocation", error.message))?,
            operation_digest: operation
                .digest()
                .map_err(|error| rejected("invalid_operation_plan", error.message))?,
            permission_digest: permission_digest.clone(),
            policy_digest: effective_policy
                .digest()
                .map_err(|error| rejected("invalid_effective_policy", error.message))?,
            descriptor_digest: registered
                .descriptor
                .digest()
                .map_err(|error| rejected("invalid_descriptor", error.message))?,
            idempotency: registered.descriptor.idempotency,
            effect_scopes: operation.required_capabilities.effects.clone(),
        };
        let key = prepared.key();

        for read_index in 0..4 {
            let records = self
                .effect_journal
                .load_effect(&key)
                .await
                .map_err(effect_journal_rejected)?;
            let projection = replay_tool_effect(&key, &records).map_err(effect_journal_rejected)?;
            let Some(projection) = projection else {
                if matches!(permission, ToolPermissionDecision::Allow)
                    && !run_cancellation.is_cancelled()
                {
                    let lease = CapabilityLease::policy(operation)
                        .map_err(|error| rejected("invalid_capability_lease", error.message))?;
                    match self
                        .effect_journal
                        .try_start_policy(
                            &prepared,
                            effect_event_id(&key, "prepared"),
                            effect_event_id(&key, "invoked"),
                            effect_attempt_id(&key),
                        )
                        .await
                    {
                        Ok(ToolPolicyStart::Invoked) => {
                            return Ok(DurableInvocationStart::Execute {
                                lease: Box::new(lease),
                            })
                        }
                        Ok(ToolPolicyStart::Unsupported) => {}
                        Err(ToolEffectError::SequenceConflict { .. }) => continue,
                        Err(error) => return Err(effect_journal_rejected(error)),
                    }
                }
                match self
                    .effect_journal
                    .append(
                        0,
                        ToolEffectEventDraft {
                            event_id: effect_event_id(&key, "prepared"),
                            key: key.clone(),
                            payload: ToolEffectEvent::Prepared {
                                effect: prepared.clone(),
                            },
                        },
                    )
                    .await
                {
                    Ok(_) | Err(ToolEffectError::SequenceConflict { .. }) => continue,
                    Err(error) => return Err(effect_journal_rejected(error)),
                }
            };
            if projection.prepared != prepared {
                return Err(rejected(
                    "call_identity_conflict",
                    "durable Tool effect identity differs for the same run_id/call_id",
                ));
            }
            match projection.phase {
                ToolEffectPhase::Prepared => {
                    // Prepared records contain intent only. Cancellation here
                    // proves the executor never crossed the durable Invoked
                    // boundary, while prior Invoked/Observed/Committed phases
                    // below still retain their conservative replay semantics.
                    if run_cancellation.is_cancelled() {
                        return Err(GuardedToolResult::Outcome {
                            outcome: ToolOutcome::Cancelled,
                            cached: false,
                        });
                    }
                    let (lease, authorization) =
                        if matches!(permission, ToolPermissionDecision::RequireApproval) {
                            let Some(capability) = approval else {
                                return Err(GuardedToolResult::ApprovalRequired {
                                    binding: approval_binding.clone(),
                                    summary: sanitize_approval_summary(
                                        &operation.summary,
                                        &invocation.tool_id,
                                    ),
                                });
                            };
                            let verified = self
                                .approval_verifier
                                .verify_and_consume(
                                    capability,
                                    approval_binding,
                                    chrono::Utc::now().timestamp_millis(),
                                )
                                .map_err(|error| {
                                    rejected(approval_error_code(error.code), error.message)
                                })?;
                            let evidence = ToolAuthorizationEvidence::Approval {
                                nonce: verified.nonce().clone(),
                            };
                            let lease = CapabilityLease::approved(operation, verified).map_err(
                                |error| rejected("invalid_capability_lease", error.message),
                            )?;
                            (lease, evidence)
                        } else {
                            let lease = CapabilityLease::policy(operation).map_err(|error| {
                                rejected("invalid_capability_lease", error.message)
                            })?;
                            (lease, ToolAuthorizationEvidence::Policy)
                        };
                    let appended = self
                        .effect_journal
                        .append(
                            projection.last_effect_seq,
                            ToolEffectEventDraft {
                                event_id: effect_event_id(&key, "invoked"),
                                key: key.clone(),
                                payload: ToolEffectEvent::Invoked {
                                    attempt_id: effect_attempt_id(&key),
                                    authorization,
                                },
                            },
                        )
                        .await;
                    match appended {
                        Ok(receipt) if !receipt.exact_duplicate => {
                            return Ok(DurableInvocationStart::Execute {
                                lease: Box::new(lease),
                            })
                        }
                        Ok(_) | Err(ToolEffectError::SequenceConflict { .. }) => continue,
                        Err(error) => return Err(effect_journal_rejected(error)),
                    }
                }
                ToolEffectPhase::Observed { outcome, .. } => {
                    let outcome_digest = outcome
                        .digest()
                        .map_err(|error| rejected("invalid_tool_outcome", error.message))?;
                    match self
                        .effect_journal
                        .append(
                            projection.last_effect_seq,
                            ToolEffectEventDraft {
                                event_id: effect_event_id(&key, "committed"),
                                key: key.clone(),
                                payload: ToolEffectEvent::Committed { outcome_digest },
                            },
                        )
                        .await
                    {
                        Ok(_) => return Ok(DurableInvocationStart::Replay { outcome }),
                        Err(ToolEffectError::SequenceConflict { .. }) => continue,
                        Err(error) => return Err(effect_journal_rejected(error)),
                    }
                }
                ToolEffectPhase::Committed { outcome, .. } => {
                    return Ok(DurableInvocationStart::Replay { outcome })
                }
                // We saw intent or an empty journal before another dispatcher
                // claimed the call. Leave its observation slot open and avoid
                // caching an inconclusive result over a later commit.
                ToolEffectPhase::Invoked { .. } if read_index > 0 => {
                    return Err(GuardedToolResult::Outcome {
                        outcome: unknown_effect("another dispatcher claimed this invocation and has no recorded outcome yet"),
                        cached: false,
                    });
                }
                ToolEffectPhase::Invoked { .. } => {
                    let reason = "durable invocation has no observation after runtime recovery";
                    match self
                        .effect_journal
                        .append(
                            projection.last_effect_seq,
                            ToolEffectEventDraft {
                                event_id: effect_event_id(&key, "unknown"),
                                key: key.clone(),
                                payload: ToolEffectEvent::EffectUnknown {
                                    reason: reason.to_owned(),
                                },
                            },
                        )
                        .await
                    {
                        Ok(_) => {
                            return Ok(DurableInvocationStart::Replay {
                                outcome: unknown_effect(reason),
                            })
                        }
                        Err(ToolEffectError::SequenceConflict { .. }) => continue,
                        Err(error) => {
                            return Ok(DurableInvocationStart::Replay {
                                outcome: unknown_effect(format!(
                                    "{reason}; journal update failed: {error}"
                                )),
                            })
                        }
                    }
                }
                ToolEffectPhase::UnknownEffect { reason, .. } => {
                    return Ok(DurableInvocationStart::Replay {
                        outcome: unknown_effect(reason),
                    })
                }
            }
        }
        Err(rejected(
            "effect_journal_contention",
            "Tool effect journal did not converge after concurrent updates",
        ))
    }

    async fn commit_durable_outcome(
        &self,
        key: &ToolEffectKey,
        outcome: ToolOutcome,
    ) -> ToolOutcome {
        for _ in 0..5 {
            let records = match self.effect_journal.load_effect(key).await {
                Ok(records) => records,
                Err(error) => {
                    return unknown_effect(format!(
                        "Tool effect completed but its journal is unavailable: {error}"
                    ))
                }
            };
            let projection = match replay_tool_effect(key, &records) {
                Ok(Some(projection)) => projection,
                Ok(None) => {
                    return unknown_effect(
                        "Tool effect completed without a durable Prepared record",
                    )
                }
                Err(error) => {
                    return unknown_effect(format!(
                        "Tool effect completed but its journal is corrupt: {error}"
                    ))
                }
            };
            match (&projection.phase, &outcome) {
                (ToolEffectPhase::Invoked { .. }, ToolOutcome::UnknownEffect { message }) => {
                    match self
                        .effect_journal
                        .append(
                            projection.last_effect_seq,
                            ToolEffectEventDraft {
                                event_id: effect_event_id(key, "unknown"),
                                key: key.clone(),
                                payload: ToolEffectEvent::EffectUnknown {
                                    reason: message.clone(),
                                },
                            },
                        )
                        .await
                    {
                        Ok(_) => return outcome,
                        Err(ToolEffectError::SequenceConflict { .. }) => continue,
                        Err(error) => {
                            return unknown_effect(format!(
                                "{message}; journal update failed: {error}"
                            ))
                        }
                    }
                }
                (ToolEffectPhase::Invoked { .. }, _) => {
                    match self
                        .effect_journal
                        .append_observation(
                            projection.last_effect_seq,
                            key,
                            effect_event_id(key, "observed"),
                            effect_event_id(key, "committed"),
                            outcome.clone(),
                        )
                        .await
                    {
                        Ok(ToolObservationStatus::Committed) => return outcome,
                        Ok(ToolObservationStatus::Observed)
                        | Err(ToolEffectError::SequenceConflict { .. }) => continue,
                        Err(error) => {
                            return unknown_effect(format!(
                                "Tool effect outcome could not be observed durably: {error}"
                            ))
                        }
                    }
                }
                (
                    ToolEffectPhase::Observed {
                        outcome: observed, ..
                    },
                    _,
                ) => {
                    if observed != &outcome {
                        return unknown_effect(
                            "durable Tool observation differs from the live outcome",
                        );
                    }
                    let outcome_digest = match outcome.digest() {
                        Ok(digest) => digest,
                        Err(error) => {
                            return unknown_effect(format!(
                                "Tool effect produced an invalid outcome: {}",
                                error.message
                            ))
                        }
                    };
                    match self
                        .effect_journal
                        .append(
                            projection.last_effect_seq,
                            ToolEffectEventDraft {
                                event_id: effect_event_id(key, "committed"),
                                key: key.clone(),
                                payload: ToolEffectEvent::Committed { outcome_digest },
                            },
                        )
                        .await
                    {
                        Ok(_) => return outcome,
                        Err(ToolEffectError::SequenceConflict { .. }) => continue,
                        Err(error) => {
                            return unknown_effect(format!(
                                "Tool effect observation was durable but commit failed: {error}"
                            ))
                        }
                    }
                }
                (
                    ToolEffectPhase::Committed {
                        outcome: committed, ..
                    },
                    _,
                ) => {
                    return if committed == &outcome {
                        committed.clone()
                    } else {
                        unknown_effect("committed Tool outcome differs from the live outcome")
                    }
                }
                (ToolEffectPhase::UnknownEffect { reason, .. }, _) => {
                    return unknown_effect(reason.clone())
                }
                (ToolEffectPhase::Prepared, _) => {
                    return unknown_effect(
                        "Tool executor was entered without a durable Invoked boundary",
                    )
                }
            }
        }
        unknown_effect("Tool effect journal did not converge while committing the outcome")
    }

    /// Releases replay and per-Run gate state once the owning Agent Run is no
    /// longer resumable in this process.
    pub fn forget_run(&self, run_id: &RunId) -> Result<(), ToolRuntimeError> {
        self.invocations
            .lock()
            .map_err(|_| ToolRuntimeError::StateUnavailable)?
            .retain(|(entry_run_id, _), _| entry_run_id != run_id);
        self.per_run_gates
            .lock()
            .map_err(|_| ToolRuntimeError::StateUnavailable)?
            .retain(|(_, entry_run_id), _| entry_run_id != run_id);
        Ok(())
    }

    fn registered_tool(
        &self,
        tool_id: &ToolId,
    ) -> Result<Option<Arc<RegisteredTool>>, ToolRuntimeError> {
        Ok(self
            .registry
            .read()
            .map_err(|_| ToolRuntimeError::StateUnavailable)?
            .get(tool_id)
            .cloned())
    }

    fn invocation_entry(
        &self,
        invocation: &ToolInvocation,
        identity: InvocationIdentity,
    ) -> Result<Arc<InvocationEntry>, Box<GuardedToolResult>> {
        let key = (invocation.run_id.clone(), invocation.call_id.clone());
        let mut invocations = self.invocations.lock().map_err(|_| {
            Box::new(rejected(
                "runtime_unavailable",
                "Tool call ledger is unavailable",
            ))
        })?;
        if let Some(entry) = invocations.get(&key) {
            if entry.identity != identity {
                return Err(Box::new(rejected(
                    "call_identity_conflict",
                    "the same run_id/call_id was reused with different content or policy",
                )));
            }
            return Ok(entry.clone());
        }
        let entry = Arc::new(InvocationEntry {
            identity,
            state: AsyncMutex::new(InvocationState::Ready),
            changed: Notify::new(),
        });
        invocations.insert(key, entry.clone());
        Ok(entry)
    }

    async fn concurrency_gate(
        &self,
        registered: &Arc<RegisteredTool>,
        invocation: &ToolInvocation,
        cancellation: &CancellationToken,
        batch: Option<&CommandBatchGate>,
    ) -> Result<Option<Arc<OwnedMutexGuard<()>>>, ToolOutcome> {
        let gate = match registered.descriptor.concurrency {
            ToolConcurrency::ParallelSafe => return Ok(None),
            ToolConcurrency::PerRunSerial | ToolConcurrency::PerRunBatch => {
                match self.per_run_gate(&invocation.tool_id, &invocation.run_id) {
                    Ok(gate) => gate,
                    Err(error) => {
                        return Err(ToolOutcome::Failed {
                            code: "runtime_unavailable".to_owned(),
                            message: error.to_string(),
                            retryable: true,
                        })
                    }
                }
            }
            ToolConcurrency::GlobalSerial => registered.global_gate.clone(),
            // Unknown future modes are conservatively serialized globally.
            _ => registered.global_gate.clone(),
        };
        tokio::select! {
            _ = cancellation.cancelled() => Err(ToolOutcome::Cancelled),
            guard = async {
                match (registered.descriptor.concurrency, batch) {
                    (ToolConcurrency::PerRunBatch, Some(group)) => group.acquire(gate).await,
                    _ => Arc::new(gate.lock_owned().await),
                }
            } => Ok(Some(guard)),
        }
    }

    fn per_run_gate(
        &self,
        tool_id: &ToolId,
        run_id: &RunId,
    ) -> Result<Arc<AsyncMutex<()>>, ToolRuntimeError> {
        let key = (tool_id.clone(), run_id.clone());
        let mut gates = self
            .per_run_gates
            .lock()
            .map_err(|_| ToolRuntimeError::StateUnavailable)?;
        if let Some(gate) = gates.get(&key).and_then(Weak::upgrade) {
            return Ok(gate);
        }
        let gate = Arc::new(AsyncMutex::new(()));
        gates.insert(key, Arc::downgrade(&gate));
        Ok(gate)
    }

    async fn execute(
        &self,
        registered: Arc<RegisteredTool>,
        execution: GuardedToolExecution,
    ) -> ToolOutcome {
        if let Err(error) = execution.lease.validate_for(
            &execution.invocation,
            &execution.operation,
            &execution.effective_policy,
        ) {
            return ToolOutcome::Rejected {
                code: "invalid_capability_lease".to_owned(),
                message: error.message,
            };
        }
        let effective_policy = execution.effective_policy.clone();
        let deadline = execution.deadline;
        let output_invocation = execution.invocation.clone();
        let cancellation = execution.cancellation.clone();
        let execution = registered.executor.execute(execution);
        let execution = AssertUnwindSafe(execution).catch_unwind();
        tokio::pin!(execution);

        let outcome = match deadline {
            Some(deadline) => {
                let timeout = tokio::time::sleep_until(deadline);
                tokio::pin!(timeout);
                tokio::select! {
                    _ = cancellation.cancelled() => {
                        let fallback = cancellation_outcome(&registered.descriptor);
                        settle_cancelled_executor(&mut execution, fallback).await
                    },
                    _ = &mut timeout => {
                        cancellation.cancel();
                        let fallback = timeout_outcome(&registered.descriptor);
                        settle_cancelled_executor(&mut execution, fallback).await
                    }
                    result = &mut execution => map_execution_result(result),
                }
            }
            None => {
                tokio::select! {
                    _ = cancellation.cancelled() => {
                        let fallback = cancellation_outcome(&registered.descriptor);
                        settle_cancelled_executor(&mut execution, fallback).await
                    },
                    result = &mut execution => map_execution_result(result),
                }
            }
        };
        // The executor future has crossed the Host's dispatch boundary. A
        // non-idempotent executor may observe the same cancellation as this
        // outer select and return `Cancelled` first; that race cannot prove
        // whether its external effect happened, so preserve the conservative
        // `UnknownEffect` contract.
        let outcome = normalize_post_dispatch_outcome(&registered.descriptor, outcome);
        normalize_completed_outcome(
            &registered.descriptor,
            registered.executor.as_ref(),
            &effective_policy,
            &output_invocation,
            self.artifact_store.as_ref(),
            &cancellation,
            outcome,
        )
        .await
    }
}

#[async_trait]
impl<S> AgentToolRuntime for GuardedToolRuntime<S>
where
    S: ApprovalCapabilityStore + 'static,
{
    fn project_model_output(
        &self,
        invocation: &ToolInvocation,
        output: &serde_json::Value,
    ) -> Result<serde_json::Value, ToolRuntimeError> {
        GuardedToolRuntime::project_model_output(self, invocation, output)
    }

    async fn failed_read_changed(
        &self,
        invocation: ToolInvocation,
        grant: &RunToolGrant,
        failure_code: &str,
    ) -> bool {
        let Some(plan) = self.plan_independent_read(invocation, grant, false).await else {
            return false;
        };
        plan.registered.executor.failed_read_changed(
            &plan.resolved_invocation,
            &plan.planned.effective_policy,
            failure_code,
        )
    }

    async fn prepare_parallel_read<'a>(
        &'a self,
        invocation: ToolInvocation,
        grant: &RunToolGrant,
        cancellation: CancellationToken,
        yield_requested: CancellationToken,
    ) -> Option<futures_util::future::BoxFuture<'a, GuardedToolResult>> {
        let dispatch = self.plan_independent_read(invocation, grant, true).await?;
        Some(
            self.dispatch(dispatch, None, cancellation, yield_requested, None)
                .boxed(),
        )
    }

    async fn prepare_command_batch<'a>(
        &'a self,
        invocations: Vec<ToolInvocation>,
        grant: &RunToolGrant,
        cancellation: CancellationToken,
        yield_requested: CancellationToken,
    ) -> Option<futures_util::future::BoxFuture<'a, Vec<GuardedToolResult>>> {
        let plans = self
            .plan_command_batch(invocations, grant, &cancellation, &yield_requested)
            .await?;
        Some(
            async move {
                let batch = CommandBatchGate::default();
                futures_util::future::join_all(plans.into_iter().map(|plan| {
                    self.dispatch(
                        plan,
                        None,
                        cancellation.clone(),
                        yield_requested.clone(),
                        Some(&batch),
                    )
                }))
                .await
            }
            .boxed(),
        )
    }

    fn observation_only(&self, model_name: &str) -> bool {
        let Ok(Some(id)) = self.resolve_tool_id(model_name) else {
            return false;
        };
        let Ok(Some(tool)) = self.registered_tool(&id) else {
            return false;
        };
        let descriptor = &tool.descriptor;
        matches!(descriptor.idempotency, ToolIdempotency::Pure)
            && descriptor.effect_scopes.iter().all(|scope| {
                matches!(
                    scope,
                    EffectScope::FilesystemRead
                        | EffectScope::ArtifactRead
                        | EffectScope::SessionRead
                )
            })
    }

    fn requires_model_observations(&self, invocation: &ToolInvocation) -> bool {
        match self.registered_tool(&invocation.tool_id) {
            Ok(Some(tool)) => tool.executor.requires_observed_arguments(invocation),
            _ => true,
        }
    }

    async fn freeze_model_observations(
        &self,
        run_id: &RunId,
        observations: &ModelToolObservations,
        pending_calls: &[ToolCallId],
    ) -> Result<FrozenToolObservations, ToolOutcome> {
        GuardedToolRuntime::freeze_model_observations(self, run_id, observations, pending_calls)
            .await
    }

    fn execution_contract_digest(&self) -> Result<Digest, ToolRuntimeError> {
        GuardedToolRuntime::execution_contract_digest(self)
    }

    fn model_tool_schemas(&self) -> Result<Vec<ModelToolSchema>, ToolRuntimeError> {
        GuardedToolRuntime::model_tool_schemas(self)
    }

    fn resolve_tool_id(&self, model_name: &str) -> Result<Option<ToolId>, ToolRuntimeError> {
        GuardedToolRuntime::resolve_tool_id(self, model_name)
    }

    fn batch_argument_error(
        &self,
        tool_id: &ToolId,
        arguments: &serde_json::Value,
    ) -> Result<Option<ToolProtocolError>, ToolRuntimeError> {
        // The advertised schema may omit supported optional arguments.
        let tool = self
            .registered_tool(tool_id)?
            .ok_or_else(|| ToolRuntimeError::UnknownTool(tool_id.clone()))?;
        Ok(tool
            .descriptor
            .model_schema()
            .validate_arguments(arguments)
            .and_then(|()| tool.executor.validate_batch_arguments(arguments))
            .err())
    }

    fn activity_evidence(
        &self,
        invocation: &ToolInvocation,
        outcome: Option<&ToolOutcome>,
    ) -> Result<Vec<ToolActivityEvidence>, ToolRuntimeError> {
        GuardedToolRuntime::activity_evidence(self, invocation, outcome)
    }

    async fn inspect_process_artifact(
        &self,
        artifact: &ToolArtifact,
    ) -> Option<ProcessObservation> {
        let bytes = self.artifact_store.as_ref()?.resolve(artifact).await.ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    async fn inspect_verification_artifact(
        &self,
        artifact: &ToolArtifact,
        capture: &mut VerificationCapture,
    ) -> Option<ProcessObservation> {
        let bytes = self.artifact_store.as_ref()?.resolve(artifact).await.ok()?;
        let status = serde_json::from_slice(&bytes).ok()?;
        capture.observe_artifact(&bytes);
        Some(status)
    }

    async fn inspect_effect(
        &self,
        key: &ToolEffectKey,
    ) -> Result<Option<ToolEffectProjection>, ToolOutcomeRecoveryError> {
        GuardedToolRuntime::inspect_effect(self, key).await
    }

    async fn recover_outcome(
        &self,
        invocation: ToolInvocation,
        run_grant: RunToolGrant,
    ) -> Result<Option<ToolOutcome>, ToolOutcomeRecoveryError> {
        GuardedToolRuntime::recover_outcome(self, invocation, run_grant).await
    }

    async fn invoke(
        &self,
        invocation: ToolInvocation,
        run_grant: RunToolGrant,
        approval: Option<ApprovalCapability>,
        run_cancellation: CancellationToken,
    ) -> GuardedToolResult {
        GuardedToolRuntime::invoke(self, invocation, run_grant, approval, run_cancellation).await
    }

    async fn invoke_with_yield(
        &self,
        invocation: ToolInvocation,
        run_grant: RunToolGrant,
        approval: Option<ApprovalCapability>,
        run_cancellation: CancellationToken,
        yield_requested: CancellationToken,
    ) -> GuardedToolResult {
        GuardedToolRuntime::invoke_with_yield(
            self,
            invocation,
            run_grant,
            approval,
            run_cancellation,
            yield_requested,
        )
        .await
    }

    async fn invoke_with_observations(
        &self,
        invocation: ToolInvocation,
        run_grant: RunToolGrant,
        approval: Option<ApprovalCapability>,
        run_cancellation: CancellationToken,
        yield_requested: CancellationToken,
        observations: &FrozenToolObservations,
    ) -> GuardedToolResult {
        GuardedToolRuntime::invoke_with_observations(
            self,
            invocation,
            run_grant,
            approval,
            run_cancellation,
            yield_requested,
            observations,
        )
        .await
    }
}

fn invocation_identity(
    invocation: &ToolInvocation,
    operation: &ToolOperationPlan,
    effective_policy: &EffectiveToolPolicy,
    permission_digest: &Digest,
    descriptor: &ToolDescriptor,
    argument_resolution: Option<&ToolArgumentResolution>,
) -> Result<InvocationIdentity, ToolProtocolError> {
    Ok(InvocationIdentity {
        tool_id: invocation.tool_id.clone(),
        args_digest: invocation.args_digest()?,
        operation_digest: operation.digest()?,
        permission_digest: permission_digest.clone(),
        policy_digest: effective_policy.digest()?,
        descriptor_digest: descriptor.digest()?,
        argument_resolution_digest: argument_resolution
            .map(|resolution| {
                serde_jcs::to_vec(resolution)
                    .map(Digest::sha256)
                    .map_err(|error| {
                        ToolProtocolError::new(
                            ToolProtocolErrorCode::InvalidInvocation,
                            error.to_string(),
                        )
                    })
            })
            .transpose()?,
    })
}

fn effect_attempt_id(key: &ToolEffectKey) -> ToolEffectAttemptId {
    ToolEffectAttemptId::new(format!(
        "attempt:{}:{}",
        key.run_id.as_str(),
        key.call_id.as_str()
    ))
}

fn effect_event_id(key: &ToolEffectKey, phase: &str) -> ToolEffectEventId {
    ToolEffectEventId::new(format!(
        "effect:{}:{}:{phase}",
        key.run_id.as_str(),
        key.call_id.as_str()
    ))
}

fn effect_journal_rejected(error: ToolEffectError) -> GuardedToolResult {
    rejected("effect_journal_unavailable", error.to_string())
}

fn tool_outcome_recovery_error(
    code: impl Into<String>,
    message: impl Into<String>,
) -> ToolOutcomeRecoveryError {
    ToolOutcomeRecoveryError {
        code: code.into(),
        message: message.into(),
    }
}

fn effect_journal_recovery_error(error: ToolEffectError) -> ToolOutcomeRecoveryError {
    tool_outcome_recovery_error("effect_journal_unavailable", error.to_string())
}

fn unknown_effect(message: impl Into<String>) -> ToolOutcome {
    ToolOutcome::UnknownEffect {
        message: message.into(),
    }
}

fn cancellation_outcome(descriptor: &ToolDescriptor) -> ToolOutcome {
    if matches!(descriptor.idempotency, ToolIdempotency::NonIdempotent) {
        unknown_effect(
            "non-idempotent Tool was cancelled after its durable invocation boundary; effect completion is unknown",
        )
    } else {
        ToolOutcome::Cancelled
    }
}

fn normalize_post_dispatch_outcome(
    descriptor: &ToolDescriptor,
    outcome: ToolOutcome,
) -> ToolOutcome {
    match outcome {
        ToolOutcome::Cancelled => cancellation_outcome(descriptor),
        outcome => outcome,
    }
}

fn timeout_outcome(descriptor: &ToolDescriptor) -> ToolOutcome {
    if matches!(descriptor.idempotency, ToolIdempotency::NonIdempotent) {
        unknown_effect(
            "non-idempotent Tool timed out after its durable invocation boundary; effect completion is unknown",
        )
    } else {
        ToolOutcome::Failed {
            code: "timeout".to_owned(),
            message: "tool execution exceeded its Host timeout".to_owned(),
            retryable: false,
        }
    }
}

async fn settle_cancelled_executor<F>(
    execution: &mut std::pin::Pin<&mut F>,
    fallback: ToolOutcome,
) -> ToolOutcome
where
    F: std::future::Future<Output = Result<ToolOutcome, Box<dyn std::any::Any + Send>>>,
{
    match tokio::time::timeout(Duration::from_millis(250), execution).await {
        Ok(result) => match map_execution_result(result) {
            outcome @ ToolOutcome::UnknownEffect { .. } => outcome,
            _ => fallback,
        },
        Err(_) => fallback,
    }
}

fn map_execution_result(result: Result<ToolOutcome, Box<dyn std::any::Any + Send>>) -> ToolOutcome {
    match result {
        Ok(outcome) => outcome,
        Err(_) => ToolOutcome::UnknownEffect {
            message: "tool executor panicked; effect completion is unknown".to_owned(),
        },
    }
}

async fn normalize_completed_outcome(
    descriptor: &ToolDescriptor,
    executor: &dyn GuardedToolExecutor,
    effective_policy: &EffectiveToolPolicy,
    invocation: &ToolInvocation,
    artifact_store: Option<&ToolArtifactStore>,
    cancellation: &CancellationToken,
    outcome: ToolOutcome,
) -> ToolOutcome {
    let ToolOutcome::Completed { output } = outcome else {
        return outcome;
    };
    let ToolOutput::Inline(output) = output else {
        return ToolOutcome::Failed {
            code: "executor_artifact_forbidden".to_owned(),
            message: "Tool executors cannot mint Artifact references; only the Host may spill validated output"
                .to_owned(),
            retryable: false,
        };
    };
    if let Err(error) = descriptor.validate_output(&output) {
        return ToolOutcome::Failed {
            code: "output_schema_violation".to_owned(),
            message: error.message,
            retryable: false,
        };
    }
    let bytes = match serde_jcs::to_vec(&output) {
        Ok(bytes) => bytes,
        Err(error) => {
            return ToolOutcome::Failed {
                code: "output_serialization_failed".to_owned(),
                message: error.to_string(),
                retryable: false,
            }
        }
    };
    let policy_max = effective_policy.bounds().max_output_bytes;
    let model_max = artifact_store
        .and_then(|store| store.inline_output_limit_for(&descriptor.tool_id))
        .map(|host| {
            executor
                .inline_output_budget(invocation)
                .map_or(host, |limit| host.min(limit.get()))
        });
    let model_fits = match model_max {
        Some(maximum) => {
            match serde_jcs::to_vec(&executor.project_model_output(invocation, &output)) {
                Ok(bytes) => bytes.len() as u64 <= maximum,
                Err(error) => {
                    return ToolOutcome::Failed {
                        code: "model_output_serialization_failed".to_owned(),
                        message: error.to_string(),
                        retryable: false,
                    }
                }
            }
        }
        None => true,
    };
    if model_fits && policy_max.is_none_or(|maximum| bytes.len() as u64 <= maximum) {
        return ToolOutcome::Completed {
            output: ToolOutput::Inline(output),
        };
    }
    let inline_max_bytes = match (policy_max, model_max) {
        (Some(policy), Some(model)) => Some(policy.min(model)),
        (policy, model) => policy.or(model),
    };
    let Some(inline_max_bytes) = inline_max_bytes else {
        return ToolOutcome::Completed {
            output: ToolOutput::Inline(output),
        };
    };
    let Some(artifact_store) = artifact_store else {
        return ToolOutcome::Failed {
            code: "output_limit_exceeded".to_owned(),
            message: "Tool output exceeded its Host inline byte limit and no Artifact store is configured"
                .to_owned(),
            retryable: false,
        };
    };
    let max_chars = artifact_store.summary_max_chars;
    let summary = executor
        .artifact_summary(&output, max_chars)
        .map(|summary| summary.chars().take(max_chars).collect::<String>())
        .filter(|summary| !summary.trim().is_empty())
        .unwrap_or_else(|| summarize_tool_output(&output, bytes.len() as u64, max_chars));
    match artifact_store
        .spill(invocation, bytes, summary, inline_max_bytes, cancellation)
        .await
    {
        Ok(artifact) => ToolOutcome::Completed {
            output: ToolOutput::Artifact(artifact),
        },
        Err(ToolArtifactError::Cancelled) => cancellation_outcome(descriptor),
        Err(error) if matches!(descriptor.idempotency, ToolIdempotency::NonIdempotent) => {
            unknown_effect(format!(
                "non-idempotent Tool completed but its result could not be persisted: {error}"
            ))
        }
        Err(error) => ToolOutcome::Failed {
            code: "artifact_persistence_failed".to_owned(),
            message: error.to_string(),
            retryable: true,
        },
    }
}

fn summarize_tool_output(output: &serde_json::Value, byte_size: u64, max_chars: usize) -> String {
    let shape = match output {
        serde_json::Value::Object(values) => {
            format!("JSON object with {} top-level fields", values.len())
        }
        serde_json::Value::Array(values) => format!("JSON array with {} items", values.len()),
        serde_json::Value::String(_) => "JSON string".to_owned(),
        serde_json::Value::Number(_) => "JSON number".to_owned(),
        serde_json::Value::Bool(_) => "JSON boolean".to_owned(),
        serde_json::Value::Null => "JSON null".to_owned(),
    };
    let preview = serde_json::to_string(output).unwrap_or_else(|_| "<unavailable>".to_owned());
    let mut chars = preview.chars();
    let mut preview = chars.by_ref().take(max_chars).collect::<String>();
    if chars.next().is_some() {
        preview.push('…');
    }
    format!("{shape}; {byte_size} bytes. Preview: {preview}")
}

fn sanitize_approval_summary(summary: &str, tool_id: &ToolId) -> String {
    const MAX_CHARS: usize = 512;
    let normalized = summary
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let normalized = if normalized.is_empty() {
        format!("Invoke Tool {}", tool_id.as_str())
    } else {
        normalized
    };
    let mut chars = normalized.chars();
    let mut bounded = chars.by_ref().take(MAX_CHARS).collect::<String>();
    if chars.next().is_some() {
        bounded.push('…');
    }
    bounded
}

fn rejected(code: impl Into<String>, message: impl Into<String>) -> GuardedToolResult {
    GuardedToolResult::Outcome {
        outcome: ToolOutcome::Rejected {
            code: code.into(),
            message: message.into(),
        },
        cached: false,
    }
}

fn approval_error_code(code: ToolProtocolErrorCode) -> &'static str {
    match code {
        ToolProtocolErrorCode::CapabilityExpired => "approval_expired",
        ToolProtocolErrorCode::CapabilityBindingMismatch => "approval_binding_mismatch",
        ToolProtocolErrorCode::CapabilityReplayed => "approval_replayed",
        ToolProtocolErrorCode::StoreFailure => "approval_store_failure",
        ToolProtocolErrorCode::InvalidCapability => "invalid_approval_capability",
        _ => "approval_validation_failed",
    }
}
