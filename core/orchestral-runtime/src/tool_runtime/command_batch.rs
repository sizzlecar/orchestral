//! Explicitly independent workspace commands share a per-Run execution gate,
//! never an authorization, command identity or effect journal entry.

use super::*;
use crate::tools::EXEC_COMMAND_ID;
use std::collections::BTreeSet;

/// Acquire only *after* claiming each invocation. A concurrent dispatcher may
/// already own a call and be waiting for the Run's gate. Holding a permit while
/// waiting for its cached result would deadlock. Only executing members retain
/// a strong reference, so the last one out always releases the gate.
#[derive(Default)]
pub(super) struct CommandBatchGate {
    active: AsyncMutex<Weak<OwnedMutexGuard<()>>>,
}

impl CommandBatchGate {
    pub(super) async fn acquire(&self, gate: Arc<AsyncMutex<()>>) -> Arc<OwnedMutexGuard<()>> {
        let mut active = self.active.lock().await;
        if let Some(permit) = active.upgrade() {
            return permit;
        }
        let permit = Arc::new(gate.lock_owned().await);
        *active = Arc::downgrade(&permit);
        permit
    }
}

impl<S: ApprovalCapabilityStore + 'static> GuardedToolRuntime<S> {
    pub(super) async fn plan_command_batch(
        &self,
        calls: Vec<ToolInvocation>,
        grant: &RunToolGrant,
        cancellation: &CancellationToken,
        yield_requested: &CancellationToken,
    ) -> Option<Vec<DispatchPlan>> {
        if !(2..=4).contains(&calls.len())
            || !self.permission_policy.allows_command_preflight()
            || cancellation.is_cancelled()
            || yield_requested.is_cancelled()
        {
            return None;
        }
        let first = &calls[0];
        let tool = self.registered_tool(&first.tool_id).ok()??;
        if first.tool_id.as_str() != EXEC_COMMAND_ID
            || tool.descriptor.concurrency != ToolConcurrency::PerRunBatch
            || !tool.executor.supports_command_batch()
        {
            return None;
        }
        // A simultaneous success must never look like a retry after failure.
        let mut ids = BTreeSet::new();
        let mut commands = BTreeSet::new();
        for call in &calls {
            let args = &call.arguments;
            if call.run_id != first.run_id
                || call.tool_id != first.tool_id
                || args["session"]["kind"] != "parallel"
                || args["sandbox_permissions"] == "require_escalated"
                || !ids.insert(&call.call_id)
                || !commands.insert(args["cmd"].as_str()?.trim())
                || tool.executor.requires_observed_arguments(call)
            {
                return None;
            }
        }
        let mut plans = Vec::with_capacity(calls.len());
        for call in calls {
            let dispatch = self
                .plan_dispatch(call, grant, &FrozenToolObservations::default())
                .await
                .ok()?;
            let plan = &dispatch.planned;
            if plan.permission != ToolPermissionDecision::Allow
                || plan.argument_resolution.is_some()
                || !plan.effective_policy.bounds().sandbox.required
                || !matches!(
                    plan.operation.risk,
                    ToolOperationRisk::Routine | ToolOperationRisk::Elevated
                )
                || !plan
                    .operation
                    .required_capabilities
                    .effects
                    .iter()
                    .all(|scope| {
                        matches!(
                            scope,
                            EffectScope::Process
                                | EffectScope::FilesystemRead
                                | EffectScope::FilesystemWrite
                                | EffectScope::EnvironmentRead
                        )
                    })
            {
                return None;
            }
            plans.push(dispatch);
        }
        Some(plans)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn joined_permit_excludes_unrelated_calls_and_is_released_before_replay_waits() {
        let gate = Arc::new(AsyncMutex::new(()));
        let batch = CommandBatchGate::default();
        let first = batch.acquire(gate.clone()).await;
        let second = batch.acquire(gate.clone()).now_or_never().unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        drop(first);
        assert!(gate.try_lock().is_err());
        let other = CommandBatchGate::default();
        assert!(other.acquire(gate.clone()).now_or_never().is_none());
        drop(second);
        assert!(gate.try_lock().is_ok());
        assert!(other.acquire(gate.clone()).now_or_never().is_some());
    }
}
