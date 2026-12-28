//! Evidence for runs without a Host-selected verification command. Account
//! for every noninteractive session independently of optional test reports.
//! Observing a process exit does not establish that the command succeeded.
use super::process_status::ProcessStatus;
use super::*;
use crate::generic_agent_checkpoint::GenericTestSelection;
use crate::tool_runtime::{test_command::DirectTest, VerificationCapture};
use crate::tools::{
    CommandLaunch, APPLY_PATCH_ID, EXEC_COMMAND_ID, FILE_EDIT_ID, FILE_WRITE_ID, WRITE_STDIN_ID,
};
use orchestral_core::tool_effect::{ToolEffectKey, ToolEffectPhase};

/// Non-blocking delivery issue for the built-in Agent. The message never
/// includes command arguments, model text or tool-supplied strings.
pub const EMPTY_TEST_REPORT_NOTICE: &str = "test_report_empty: An exit-0 command printed a test report with no confirmed passing tests. Do not count that report as a pass.";

// Each capture already has a combined 1 MiB limit. Bound concurrent captures
// independently of the number of sessions a custom tool runtime permits.
const MAX_PENDING: usize = 8;
// No optional store lookup may hold up the Run indefinitely. Share the
// artifact wait allowance across all commands in the Run.
const IO_BUDGET: Duration = Duration::from_millis(250);

// Keep the launch identity across polls. A command started before a
// mutation cannot verify it, even if the terminal poll comes afterwards.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct TestCommand {
    pub(super) cmd: String,
    pub(super) workdir: Option<String>,
    pub(super) escalated: bool,
}

impl TestCommand {
    // Only digests cross a Run boundary. Model call IDs, background
    // process IDs, command text and output are all local to one Run.
    fn identity(&self) -> Digest {
        self.identity_for(&self.cmd)
    }

    fn identity_for(&self, cmd: &str) -> Digest {
        let key = ("test-command/v1", cmd, &self.workdir, self.escalated);
        Digest::sha256(serde_json::to_vec(&key).expect("strings and booleans serialize"))
    }
}

struct PendingCommand {
    command: TestCommand,
    capture: VerificationCapture,
    // IDs only. The reviewer may reuse earlier visible chunks, never
    // archived output that was not shown to the drafting model.
    earlier: Option<Vec<ModelToolCallId>>,
    changed: bool,
    receipts_at_launch: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReceiptKind {
    Direct,
    // Only the entire list has an exit status and a retry identity.
    List,
    // A complete zero exit can become stale after a write. Until then
    // it must not consume space reserved for required review evidence.
    ObservedList,
    // Partial results require review but cannot settle a check, even
    // when the process returned zero and some tests did pass.
    IncompleteSelection,
    // These two kinds supply context only. Neither can settle any check.
    RetryContext,
    AmbiguousList,
}

impl ReceiptKind {
    fn context_only(self) -> bool {
        matches!(
            self,
            Self::RetryContext | Self::AmbiguousList | Self::IncompleteSelection
        )
    }
}

pub(super) struct TestReceipt {
    pub(super) call: ModelToolCallId,
    pub(super) command: TestCommand,
    pub(super) exit: i64,
    pub(super) stale: bool,
    // Source coordinates expire at the next edit. Only the fact of a
    // matching change goes to the reviewer, never a path from test output.
    failure_site: Option<(String, u64)>,
    pub(super) failure_site_changed: bool,
    pub(super) kind: ReceiptKind,
    pub(super) earlier: Vec<ModelToolCallId>,
    complete: bool,
    // A focused failure carries one case identity. Other named reports
    // bind the command and complete selection, independently of the exit.
    named: Option<Digest>,
    // Bounded case identities allow additions when rechecking a suite.
    selected_cases: BTreeSet<Digest>,
}

impl TestReceipt {
    fn selection(&self) -> Option<GenericTestSelection> {
        let key = self.named.as_ref()?;
        Some(if self.selected_cases.is_empty() {
            GenericTestSelection::Exact(key.clone())
        } else {
            GenericTestSelection::Cases(self.selected_cases.clone())
        })
    }

    // Once a passing selection is known, an unchanged command is insufficient:
    // it might select a sibling after an edit. Compare in both poll orders.
    fn refreshes_same_command(&self, earlier: &Self) -> bool {
        self.command == earlier.command
            && (earlier.named.is_none()
                || self.named == earlier.named
                || (!earlier.selected_cases.is_empty()
                    && earlier.selected_cases.is_subset(&self.selected_cases)))
    }
}

// Only command and selection digests can outlive a Run. Never carry a receipt
// (including its model call ID) into another Run's review.
#[derive(Clone, Default)]
pub(super) struct TestHistory {
    pub(super) stale: BTreeSet<Digest>,
    pub(super) failed: BTreeSet<Digest>,
    pub(super) incomplete: BTreeSet<Digest>,
    // A possible future invalidation, never evidence that a test passed.
    pub(super) fresh: BTreeSet<Digest>,
    pub(super) selections: BTreeMap<Digest, GenericTestSelection>,
}

impl TestHistory {
    pub(super) fn needs_review(&self) -> bool {
        !self.stale.is_empty() || !self.failed.is_empty() || !self.incomplete.is_empty()
    }

    // A local failure is evidence for the next decision, not permission
    // to edit. Never replay this advice from another Run's failed commands.
    pub(super) fn planning_notice(
        &self,
        local_stale: bool,
        local_failed: bool,
    ) -> Option<&'static str> {
        self.recheck_notice(local_stale).or_else(|| {
            (local_failed && !self.failed.is_empty() && self.fresh.is_empty()).then_some(
                "Distinguish the reported symptom from the requested outcome. Compare the failure with both. If asked to fix the behavior it exposes, repair and recheck within scope. For diagnosis only, leave files unchanged.",
            )
        })
    }

    // A different command can supply newer results without settling the
    // original scope. Only change the planning hint, never the review gate.
    pub(super) fn recheck_notice(&self, local_stale: bool) -> Option<&'static str> {
        if self.stale.is_empty() && !local_stale {
            None
        } else if self.fresh.is_empty() {
            Some("Files changed after a test started. Recheck affected tests before claiming they pass on the final version, or state what remains unverified.")
        } else {
            Some("Some results predate edits. Use each newer result only for what it checked. Avoid redundant runs. Honor requested repeats. Verify or disclose gaps.")
        }
    }
}

impl From<&GenericModelContextTrace> for TestHistory {
    fn from(trace: &GenericModelContextTrace) -> Self {
        Self {
            stale: trace.stale_test_commands.clone(),
            failed: trace.failed_test_commands.clone(),
            incomplete: trace.incomplete_test_commands.clone(),
            fresh: trace.fresh_test_commands.clone(),
            selections: trace.test_selections.clone(),
        }
    }
}

// A shell list can supply context for an existing review. Its status belongs
// to the list as a whole and never settles a standalone test identity.
pub(super) struct TestChain {
    pub(super) call: ModelToolCallId,
    pub(super) command: TestCommand,
    pub(super) exit: i64,
}

#[derive(Default)]
pub(super) struct CommandEvidence {
    pub(super) supplemental: Option<TestChain>,
    outstanding: BTreeSet<u64>,
    // A cancelled or timed-out artifact read may still be recoverable.
    unconfirmed: BTreeSet<ToolCallId>,
    replay_incomplete: bool,
    lost: bool,
    pending: BTreeMap<u64, PendingCommand>,
    seen: BTreeSet<ToolCallId>,
    artifact_wait: Duration,
    empty: BTreeSet<ModelToolCallId>,
    // Empty receipts stay visible for this Run's review. Carry only the
    // last unresolved receipt position per selection into retry matching.
    incomplete: BTreeMap<Digest, usize>,
    // Terminal call, original launch text (including across polls) and exit.
    // Never recover a command from an earlier Run by model call ID alone.
    tests: Vec<TestReceipt>,
    // Nonzero exits without a subsequent matching successful run.
    failed: BTreeSet<ModelToolCallId>,
    // A failed list showed an earlier failing case passing before a
    // different target failed. Only the latest test can reserve this way.
    mixed_list: Option<ModelToolCallId>,
    // A broad run can establish that a focused failure was rechecked.
    // Remember the dependency so a later edit also invalidates that case.
    covered: BTreeMap<ModelToolCallId, Digest>,
    // Successful exits before a write that lack a matching later rerun.
    stale: BTreeSet<ModelToolCallId>,
    prior: TestHistory,
    review: bool,
    metadata_only: bool,
}

impl CommandEvidence {
    pub(super) fn issue(&self) -> Option<&'static str> {
        (!self.empty.is_empty()).then_some(EMPTY_TEST_REPORT_NOTICE)
    }

    pub(super) fn empty_reports(&self) -> &BTreeSet<ModelToolCallId> {
        &self.empty
    }

    pub(super) fn has_partial_selection(&self) -> bool {
        self.tests
            .iter()
            .any(|test| test.kind == ReceiptKind::IncompleteSelection)
    }

    // Classify a mixed list exactly once in the trace. Keep both failed
    // command identities and both original receipts for actual review.
    pub(super) fn trace_failures(&self) -> BTreeSet<ModelToolCallId> {
        let mut failures = self.failed.clone();
        if let Some(id) = &self.mixed_list {
            failures.remove(id);
        }
        failures
    }

    // Before a successful retry the call is still a failure. Afterwards
    // only its relationship to the new result remains ambiguous. A call
    // must never be recorded in both checkpoint categories.
    pub(super) fn ambiguous_reports(&self) -> BTreeSet<ModelToolCallId> {
        self.tests
            .iter()
            .filter(|test| {
                matches!(
                    test.kind,
                    ReceiptKind::AmbiguousList | ReceiptKind::IncompleteSelection
                ) || (test.failure_site_changed && !self.failed.contains(&test.call))
            })
            .map(|test| test.call.clone())
            .chain(self.mixed_list.iter().cloned())
            .collect()
    }

    // Preserve the last tool opportunity for a lone failure or stale
    // report. Once one failing case has actually passed but another check
    // failed, leave room to report both outcomes and review the draft.
    pub(super) fn reserve_review_step(&self) -> bool {
        if self.unsettled() {
            return false;
        }
        if self.review
            || self.mixed_list.is_some()
            || (self.failed.is_empty() && self.stale.is_empty() && self.has_changed_failure_site())
        {
            return true;
        }
        if self.failed.is_empty() || self.covered.is_empty() {
            return false;
        }
        let history = self.history();
        self.tests.iter().any(|test| {
            self.covered.contains_key(&test.call)
                && !self.failed.contains(&test.call)
                && history.fresh.contains(&test.command.identity())
        })
    }

    pub(super) fn has_changed_failure_site(&self) -> bool {
        self.tests.iter().any(|test| test.failure_site_changed)
    }

    pub(super) fn needs_review(&self) -> bool {
        self.review
            || self.has_changed_failure_site()
            || !self.failed.is_empty()
            || !self.stale.is_empty()
            || self.prior.needs_review()
    }

    pub(super) fn failed_reports(&self) -> &BTreeSet<ModelToolCallId> {
        &self.failed
    }

    // Only edited() puts a covered failure back into the pending set.
    // A new failure has its own call ID, even for the same command.
    pub(super) fn failures_only_from_edits(&self) -> bool {
        !self.failed.is_empty()
            && !self.has_prior_failure()
            && self.failed.iter().all(|id| self.covered.contains_key(id))
    }

    pub(super) fn continuing(prior: TestHistory) -> Self {
        Self {
            prior,
            ..Self::default()
        }
    }

    pub(super) fn has_prior_stale(&self) -> bool {
        !self.prior.stale.is_empty()
    }

    pub(super) fn has_prior_failure(&self) -> bool {
        !self.prior.failed.is_empty()
    }

    pub(super) fn has_prior_incomplete(&self) -> bool {
        !self.prior.incomplete.is_empty()
    }

    pub(super) fn history(&self) -> TestHistory {
        let mut history = self.prior.clone();
        history.incomplete.extend(self.incomplete.keys().cloned());
        for test in &self.tests {
            if test.kind.context_only() {
                continue;
            }
            let failed = self.failed.contains(&test.call);
            let stale = self.stale.contains(&test.call);
            let key = test.command.identity();
            if failed {
                history.failed.insert(key.clone());
            } else if stale {
                history.stale.insert(key.clone());
            } else if self.covered.contains_key(&test.call)
                || (test.exit == 0
                    && test.complete
                    && !test.stale
                    && !self.empty.contains(&test.call))
            {
                history.fresh.insert(key.clone());
            } else {
                continue;
            }
            // A successful substitution must not replace the unresolved
            // selection when saving the next turn's starting evidence.
            if let Some(selection) = test.selection() {
                if failed || stale {
                    match history.selections.entry(key) {
                        std::collections::btree_map::Entry::Vacant(entry) => {
                            entry.insert(selection);
                        }
                        std::collections::btree_map::Entry::Occupied(mut entry) => {
                            entry.get_mut().require_also(selection);
                        }
                    }
                } else if !history.failed.contains(&key)
                    && !history.stale.contains(&key)
                    && !self.prior.selections.contains_key(&key)
                {
                    history.selections.insert(key, selection);
                }
            }
        }
        // A delayed poll of an older process can follow a newer failure.
        history.fresh.retain(|key| {
            !history.failed.contains(key)
                && !history.stale.contains(key)
                && !history.incomplete.contains(key)
        });
        history.selections.retain(|key, _| {
            history.fresh.contains(key)
                || history.stale.contains(key)
                || history.failed.contains(key)
        });
        history
    }

    pub(super) fn stale_reports(&self) -> &BTreeSet<ModelToolCallId> {
        &self.stale
    }

    // This signal cannot promote a failed test to a pass, invalidate a
    // passing exit, or authorize an edit. Only match primary-workspace
    // updates against fresh, unresolved observations in this Run.
    fn observe_changed_sites(&mut self, output: &ToolOutput) {
        let ToolOutput::Inline(value) = output else {
            return;
        };
        let Some(changes) = value["changes"].as_array() else {
            return;
        };
        for test in &mut self.tests {
            let Some((path, line)) = &test.failure_site else {
                continue;
            };
            if !test.stale && self.failed.contains(&test.call) {
                test.failure_site_changed = changes.iter().any(|change| {
                    change["operation"] == "update"
                        && change["path"].as_str() == Some(path.as_str())
                        && change["removed_lines"]
                            .as_array()
                            .is_some_and(|lines| lines.iter().any(|n| n.as_u64() == Some(*line)))
                });
            }
        }
    }

    fn edited(&mut self) {
        self.mixed_list = None;
        self.supplemental = None;
        // Only an observed, successful built-in mutation can invalidate a
        // previous turn. This Run's checks still use their own receipts.
        self.prior.stale.append(&mut self.prior.fresh);
        self.failed.extend(self.covered.keys().cloned());
        for launch in self.pending.values_mut() {
            launch.changed = true;
        }
        for test in &mut self.tests {
            test.failure_site = None;
            // A failed process can include passing subtests. The private
            // receipt predates the edit even though its exit remains failed.
            if test.kind.context_only() || test.exit != 0 {
                test.stale = true;
            } else if !self.empty.contains(&test.call) {
                test.stale = true;
                self.stale.insert(test.call.clone());
            }
        }
    }

    // Keep the original scope and launch order. Do not include arbitrary
    // commands in a review just because they contain the word "test".
    fn combined_retry(&self, command: &TestCommand) -> bool {
        let Some(first) = DirectTest::conjunction_head(&command.cmd) else {
            return false;
        };
        self.unresolved(command, first)
    }

    fn unresolved(&self, command: &TestCommand, first: &str) -> bool {
        let key = command.identity_for(first);
        self.prior.failed.contains(&key)
            || self.prior.incomplete.contains(&key)
            || self.prior.stale.contains(&key)
            || self.tests.iter().any(|previous| {
                (self.failed.contains(&previous.call) || self.stale.contains(&previous.call))
                    && previous.command.cmd == first
                    && previous.command.workdir == command.workdir
                    && previous.command.escalated == command.escalated
            })
    }

    // Optional review context never marks a test as passed. A successful
    // literal AND list reached its later checks. On failure, only identify
    // a test at the head, since a preceding command may have stopped it.
    fn related_test_chain(&self, command: &TestCommand, success: bool) -> bool {
        if success {
            // A passing sibling must never displace a failed chain.
            if self
                .supplemental
                .as_ref()
                .is_some_and(|chain| chain.exit != 0)
            {
                return false;
            }
            if matches!(
                DirectTest::after_checks(&command.cmd),
                None | Some(DirectTest::OptionalNpm)
            ) {
                // Keep the full process observation for an exact retry.
                // Never credit the last command with the list's output.
                let Some(retry) = DirectTest::context_retry(&command.cmd) else {
                    return false;
                };
                // This exact scope may be inherited from an earlier Run,
                // whose call IDs and receipts are intentionally absent.
                return self.unresolved(command, retry)
                    || self.incomplete.contains_key(&command.identity_for(retry));
            }
        } else {
            let Some((head, tail)) = command.cmd.split_once("&&") else {
                return false;
            };
            if tail.trim().is_empty() || DirectTest::classify(head, false).is_none() {
                return false;
            }
        }
        self.tests.iter().any(|test| {
            test.command.workdir == command.workdir
                && test.command.escalated == command.escalated
                && (self.failed.contains(&test.call)
                    || (success
                        && (self.empty.contains(&test.call)
                            || self.stale.contains(&test.call)
                            || test.kind == ReceiptKind::IncompleteSelection)))
        })
    }

    // Compare local receipts available at launch and exact inherited identities.
    // A check-only prefix may refresh a stale, identical suite, but cannot
    // resolve a direct failure. Never resolve a failed command list here.
    fn match_recheck(
        &mut self,
        test: &mut TestReceipt,
        receipts_at_launch: usize,
        capture: &VerificationCapture,
    ) -> Option<Digest> {
        if self.empty.contains(&test.call) {
            return None;
        }
        let names = capture.named_recheck(&test.command.cmd, test.exit)?;
        // A late poll can describe a pre-edit selection, even on failure.
        // It cannot itself refresh any earlier command.
        let current_pass = !test.stale && test.exit == 0;

        if current_pass && !self.prior.selections.is_empty() {
            let key = test.command.identity();
            if self
                .prior
                .selections
                .get(&key)
                .is_some_and(|selection| names.covers(selection, self.prior.failed.contains(&key)))
            {
                // record_test can now resolve this exact command.
                self.prior.selections.remove(&key);
            }
        }
        // A check-only prefix can refresh a stale direct invocation.
        // Keep failed and incomplete identities and never do the reverse.
        if current_pass && !self.prior.stale.is_empty() {
            let direct = DirectTest::report_command(&test.command.cmd);
            if direct != test.command.cmd {
                let key = test.command.identity_for(direct);
                if self.prior.stale.contains(&key) {
                    if self
                        .prior
                        .selections
                        .get(&key)
                        .is_none_or(|s| names.covers(s, false))
                    {
                        self.prior.stale.remove(&key);
                        if !self.prior.failed.contains(&key) {
                            self.prior.selections.remove(&key);
                        }
                    } else if test.kind == ReceiptKind::ObservedList {
                        // Show the current (different) selection to review.
                        test.kind = ReceiptKind::List;
                    }
                }
            }
        }
        if current_pass && (!self.failed.is_empty() || !self.stale.is_empty()) {
            for earlier in self.tests.iter().take(receipts_at_launch) {
                let Some(key) = &earlier.named else { continue };
                if earlier.kind != ReceiptKind::Direct
                    || earlier.command.workdir != test.command.workdir
                    || earlier.command.escalated != test.command.escalated
                {
                    continue;
                }
                if earlier.exit == 0 {
                    if key == &names.fingerprint
                        || (test.kind == ReceiptKind::Direct
                            && self.stale.contains(&earlier.call)
                            && names.refreshes(&earlier.command.cmd, key))
                    {
                        self.stale.remove(&earlier.call);
                    }
                } else if (test.kind == ReceiptKind::Direct
                    || self.covered.get(&earlier.call) == Some(&names.fingerprint))
                    && names.settles_failure(
                        key,
                        earlier.command == test.command,
                        &earlier.selected_cases,
                    )
                    && self.failed.remove(&earlier.call)
                {
                    self.covered
                        .insert(earlier.call.clone(), names.fingerprint.clone());
                }
            }
        }
        let (key, cases) = names.into_selection();
        test.selected_cases = cases;
        Some(key)
    }

    fn mixed_repair(
        &self,
        command: &TestCommand,
        exit: i64,
        capture: &VerificationCapture,
    ) -> bool {
        if self.failed.is_empty() {
            return false;
        }
        let Some(passed) = capture.mixed_prefix_cases(&command.cmd, exit) else {
            return false;
        };
        self.tests.iter().any(|test| {
            test.exit != 0
                && self.failed.contains(&test.call)
                && test.command.workdir == command.workdir
                && test.command.escalated == command.escalated
                && test.named.as_ref().is_some_and(|id| passed.contains(id))
        })
    }

    fn record_test(
        &mut self,
        mut test: TestReceipt,
        receipts_at_launch: usize,
        capture: &VerificationCapture,
    ) {
        if self.empty.contains(&test.call) || test.kind == ReceiptKind::IncompleteSelection {
            self.incomplete
                .insert(test.command.identity(), self.tests.len() + 1);
        }
        // Polls can arrive in either order. Only a complete matching
        // execution launched after the latest write can supersede one
        // that began before it. Keep both observations for other reviews.
        if test.kind.context_only() {
            self.tests.push(test);
            return;
        }
        test.named = self.match_recheck(&mut test, receipts_at_launch, capture);
        if test.exit != 0 {
            self.failed.insert(test.call.clone());
        } else if !self.empty.contains(&test.call) {
            if test.stale {
                // A later launch can finish first. Keep the newer receipt
                // visible alongside the stale one in any subsequent review.
                let fresh = self.tests.iter_mut().rev().find(|other| {
                    other.refreshes_same_command(&test)
                        && !other.kind.context_only()
                        && other.exit == 0
                        && other.complete
                        && !other.stale
                        && !self.empty.contains(&other.call)
                });
                if let Some(other) = fresh {
                    if other.kind == ReceiptKind::ObservedList {
                        other.kind = ReceiptKind::List;
                        if self
                            .supplemental
                            .as_ref()
                            .is_some_and(|extra| extra.call == other.call)
                        {
                            self.supplemental = None;
                        }
                    }
                } else {
                    self.stale.insert(test.call.clone());
                }
            } else if test.complete {
                let key = test.command.identity();
                // Never clear a later empty selection with a delayed poll of
                // an earlier launch, or with a silent exit. Removing the
                // review obligation does not certify a test as passed.
                if !capture.is_silent() {
                    self.prior.incomplete.remove(&key);
                    if self
                        .incomplete
                        .get(&key)
                        .is_some_and(|end| *end <= receipts_at_launch)
                    {
                        self.incomplete.remove(&key);
                    }
                }
                // A recognized selection needs a matching named report.
                // Silence or a different set of tests cannot erase it.
                if !self.prior.selections.contains_key(&key) {
                    self.prior.stale.remove(&key);
                    self.prior.failed.remove(&key);
                    self.prior.fresh.remove(&key);
                }
                if !self.failed.is_empty() || !self.covered.is_empty() {
                    // Receiving the last chunk of an older process is not
                    // a retry. Only settle failures known at launch.
                    for earlier in self.tests.iter().take(receipts_at_launch) {
                        // A positional filter can now select a sibling. Once
                        // a failing case is known, only match_recheck can settle
                        // it, even if the command itself is identical.
                        if earlier.named.is_none() && earlier.command == test.command {
                            self.failed.remove(&earlier.call);
                        }
                    }
                }
                if !self.stale.is_empty() {
                    for other in self
                        .tests
                        .iter()
                        .filter(|other| test.refreshes_same_command(other))
                    {
                        self.stale.remove(&other.call);
                    }
                }
            }
        }
        self.tests.push(test);
    }

    fn interrupted_poll(&mut self, id: u64) {
        if let Some(pending) = self.pending.get_mut(&id) {
            // The process can still finish. Retain its launch identity,
            // but no longer count its capture as a complete recheck.
            pending.capture.unavailable();
        }
    }

    pub(super) fn tests(&self) -> &[TestReceipt] {
        &self.tests
    }

    pub(super) fn unsettled(&self) -> bool {
        self.lost
            || self.replay_incomplete
            || !self.unconfirmed.is_empty()
            || !self.outstanding.is_empty()
    }

    pub(super) async fn exit_issue(
        &mut self,
        inner: &GenericInner,
        request: &AgentStartRequest,
        cancellation: &CancellationToken,
    ) -> Option<String> {
        // Once the draft has been generated, a status-only replay cannot
        // safely reconstruct missing tests or edits in its context trace.
        if self.replay_incomplete {
            return Some(Self::unavailable());
        }
        if !self.unconfirmed.is_empty() {
            // Rebuild in dispatch order: an unreadable launch may have
            // already been followed by its matching terminal poll. Never
            // issue a new tool call or trust a model-visible preview.
            let mut check = Self {
                metadata_only: true,
                unconfirmed: self.unconfirmed.clone(),
                ..Self::default()
            };
            tokio::select! {
                _ = cancellation.cancelled() => return Some(Self::unavailable()),
                result = tokio::time::timeout(Duration::from_secs(2), check.replay(inner, request)) => {
                    if !matches!(result, Ok(true)) {
                        return Some(Self::unavailable());
                    }
                }
            }
            self.outstanding = check.outstanding;
            self.lost |= check.lost;
            self.unconfirmed = check.unconfirmed;
        }
        self.verdict()
    }

    fn unavailable() -> String {
        "verification_unavailable: could not confirm the command's exit status. Inspect existing effects before retrying.".to_owned()
    }

    fn verdict(&self) -> Option<String> {
        if let Some(id) = self.outstanding.first() {
            Some(format!(
                "verification_pending: no exit recorded for noninteractive command session_id={id}. The draft is unverified. Inspect existing effects before retrying."
            ))
        } else {
            self.unsettled().then(Self::unavailable)
        }
    }

    // Observe the guarded outcome before projection. Only a terminal
    // observation for the same session settles an outstanding command.
    pub(super) async fn observe(
        &mut self,
        runtime: &dyn AgentToolRuntime,
        invocation: &ToolInvocation,
        outcome: &ToolOutcome,
    ) {
        let args = &invocation.arguments;
        let prior = match invocation.tool_id.as_str() {
            FILE_EDIT_ID | FILE_WRITE_ID | APPLY_PATCH_ID => {
                let ToolOutcome::Completed { output } = outcome else {
                    return;
                };
                if self.metadata_only || !self.seen.insert(invocation.call_id.clone()) {
                    return;
                }
                // Exact edits can succeed without writing. Only an explicit
                // no-op receipt preserves existing observations.
                if invocation.tool_id.as_str() == FILE_EDIT_ID
                    && matches!(output, ToolOutput::Inline(v)
                        if v["changed_files"].as_u64() == Some(0)
                            && v["changes"].as_array().is_some_and(Vec::is_empty))
                {
                    return;
                }
                if invocation.tool_id.as_str() != FILE_WRITE_ID && args.get("workspace").is_none() {
                    self.observe_changed_sites(output);
                }
                self.edited();
                return;
            }
            EXEC_COMMAND_ID => None,
            WRITE_STDIN_ID => {
                let Some(id) = args["session_id"].as_u64() else {
                    return;
                };
                Some(id)
            }
            _ => return,
        };
        let ToolOutcome::Completed { output } = outcome else {
            if let Some(id) = prior {
                self.interrupted_poll(id);
            }
            return;
        };
        if !self.seen.insert(invocation.call_id.clone()) {
            return;
        }
        let mut report = match prior {
            Some(id) => self
                .pending
                .remove(&id)
                .filter(|_| super::verification::is_stdin_poll(args)),
            None if !self.metadata_only => args["cmd"].as_str().map(|cmd| PendingCommand {
                command: TestCommand {
                    cmd: cmd.to_owned(),
                    // Both forms select the default command directory. Do
                    // not resolve other paths here or follow mutable links.
                    workdir: args["workdir"]
                        .as_str()
                        .filter(|path| std::path::Path::new(path) != std::path::Path::new("."))
                        .map(str::to_owned),
                    escalated: args["sandbox_permissions"] == "require_escalated",
                },
                capture: VerificationCapture::default(),
                earlier: Some(Vec::new()),
                changed: false,
                receipts_at_launch: self.tests.len(),
            }),
            None => None,
        };
        let required = match prior {
            Some(id) => self.outstanding.contains(&id),
            None => {
                CommandLaunch::parse(args).is_ok_and(|launch| !launch.tty && !launch.stdin_open)
            }
        };
        if !required && report.is_none() {
            return;
        }

        // If a Steer interrupts an artifact lookup, don't silently turn a
        // missing launch observation into a clean exit. Polls stay pending.
        if required {
            self.unconfirmed.insert(invocation.call_id.clone());
        }
        let artifact = matches!(output, ToolOutput::Artifact(_));
        let left = IO_BUDGET.saturating_sub(self.artifact_wait);
        if artifact && left.is_zero() && !self.metadata_only {
            // Resolve only necessary metadata at delivery if the optional
            // Run-wide capture budget is exhausted.
            return;
        }
        // Review can see just the terminal call. It contains the entire
        // report only if all earlier observations were intact and silent.
        let previous_bytes = report.as_ref().map_or(0, |r| r.capture.output_bytes());
        let silent_until_now = report.as_ref().is_some_and(|r| r.capture.is_silent());
        let observe = ProcessStatus::observe(
            runtime,
            output,
            report.as_mut().map(|pending| &mut pending.capture),
        );
        let status = if artifact && !self.metadata_only {
            let start = tokio::time::Instant::now();
            let result = tokio::time::timeout(left, observe).await;
            self.artifact_wait += start.elapsed();
            result.ok().flatten()
        } else {
            observe.await
        };
        if status.is_some() {
            self.unconfirmed.remove(&invocation.call_id);
        }
        match status {
            Some(ProcessStatus::Running(id)) if prior.is_none_or(|p| p == id) => {
                if required {
                    self.outstanding.insert(id);
                }
                if let Some(mut report) = report {
                    if report.capture.output_bytes() > previous_bytes {
                        if let Some(earlier) = &mut report.earlier {
                            if earlier.len() < 16 {
                                earlier.push(ModelToolCallId::new(invocation.call_id.as_str()));
                            } else {
                                // Never present a suffix as an uninterrupted sequence.
                                report.earlier = None;
                            }
                        }
                    }
                    if self.pending.remove(&id).is_none() && self.pending.len() < MAX_PENDING {
                        self.pending.insert(id, report);
                    }
                }
            }
            Some(ProcessStatus::Exited(code)) => {
                if let Some(id) = prior {
                    self.outstanding.remove(&id);
                }
                if let Some(PendingCommand {
                    command,
                    capture,
                    earlier,
                    changed,
                    receipts_at_launch,
                }) = report
                {
                    let call = ModelToolCallId::new(invocation.call_id.as_str());
                    // A check can short-circuit before the first test. Track
                    // failures against the complete AND list, never a member.
                    let list = required
                        .then(|| DirectTest::after_checks(&command.cmd))
                        .flatten();
                    let empty_report = code == 0 && capture.empty_tests_for(&command.cmd);
                    let entry = if required {
                        DirectTest::classify(
                            &command.cmd,
                            empty_report || capture.has_unittest_summary(),
                        )
                    } else {
                        None
                    };
                    // An optional package script can exit successfully without
                    // running anything. Do not let that settle an earlier failure.
                    let empty = empty_report
                        || (code == 0
                            && entry.or(list) == Some(DirectTest::OptionalNpm)
                            && capture.no_script_output());
                    if empty {
                        self.empty.insert(call.clone());
                    }
                    let kind = if code == 0
                        && !empty
                        && (entry.is_some() || list.is_some())
                        && capture.incomplete_exact_selection(&command.cmd)
                    {
                        Some(ReceiptKind::IncompleteSelection)
                    } else if entry.is_some() {
                        Some(ReceiptKind::Direct)
                    } else if list.is_some()
                        && code == 0
                        && !empty
                        && (list == Some(DirectTest::OptionalNpm)
                            || capture.has_empty_list_prefix())
                    {
                        // The tail can mask a missing script or add output
                        // after an empty suite. Don't erase a prior failure.
                        Some(ReceiptKind::AmbiguousList)
                    } else if list.is_some()
                        && (code != 0 || empty || self.unresolved(&command, &command.cmd))
                    {
                        Some(ReceiptKind::List)
                    } else if required
                        && prior.is_none()
                        && code == 0
                        && !changed
                        && self.needs_review()
                        && capture.is_complete()
                        && self.combined_retry(&command)
                    {
                        // A terminal poll may only contain an output suffix.
                        Some(ReceiptKind::RetryContext)
                    } else if list.is_some() && capture.is_complete() {
                        Some(ReceiptKind::ObservedList)
                    } else {
                        None
                    };
                    if matches!(kind, None | Some(ReceiptKind::ObservedList))
                        && required
                        && !empty
                        && silent_until_now
                        && !changed
                        && capture.is_complete()
                        // The reviewer cannot reconstruct launch order from
                        // a late poll. Never present it as a newer retry.
                        && (code != 0 || receipts_at_launch == self.tests.len())
                        && self.related_test_chain(&command, code == 0)
                    {
                        self.supplemental = Some(TestChain {
                            call: call.clone(),
                            command: command.clone(),
                            exit: code,
                        });
                    }
                    if let Some(kind) = kind {
                        // No intervening test or edit may have changed the
                        // relationship between the failure and this list.
                        self.mixed_list = (kind == ReceiptKind::List
                            && code != 0
                            && !changed
                            && receipts_at_launch == self.tests.len()
                            && self.mixed_repair(&command, code, &capture))
                        .then(|| call.clone());
                        self.review |= empty
                            || matches!(
                                kind,
                                ReceiptKind::AmbiguousList | ReceiptKind::IncompleteSelection
                            );
                        let failure_site = if kind == ReceiptKind::Direct
                            && code == 101
                            && !changed
                            && !command.escalated
                            && command.workdir.is_none()
                        {
                            capture.failed_test_site(&command.cmd)
                        } else {
                            None
                        };
                        self.record_test(
                            TestReceipt {
                                call,
                                failure_site,
                                failure_site_changed: false,
                                command,
                                exit: code,
                                kind,
                                earlier: earlier
                                    .filter(|_| code != 0 && capture.is_complete())
                                    .unwrap_or_default(),
                                stale: changed && !empty,
                                complete: capture.is_complete(),
                                named: None,
                                selected_cases: BTreeSet::new(),
                            },
                            receipts_at_launch,
                            &capture,
                        );
                    }
                }
            }
            _ => {}
        }
    }

    // Only a recovered Run needs to read old effects. Use the committed
    // exchanges in dispatch order, never render text or redispatch a tool.
    pub(super) async fn restore(
        &mut self,
        inner: &GenericInner,
        request: &AgentStartRequest,
        cancellation: &CancellationToken,
    ) {
        tokio::select! {
            _ = cancellation.cancelled() => {},
            // Recover writes and launch order before projecting a model
            // request. The shorter capture allowance still bounds artifacts.
            result = tokio::time::timeout(Duration::from_secs(2), self.replay(inner, request)) => {
                self.replay_incomplete = !matches!(result, Ok(true));
            },
        }
        // An interrupted process cannot be joined to a new session with a
        // recycled number. Already completed reports remain observations.
        self.pending.clear();
    }

    async fn replay(&mut self, inner: &GenericInner, request: &AgentStartRequest) -> bool {
        let Some(tools) = &inner.tools else {
            return true;
        };
        let spec = &request.run.spec;
        let Ok(records) = inner
            .session_journal
            .load_checked_session(&spec.session_id)
            .await
        else {
            return false;
        };
        // Recovery marks lost processes before resuming. Do not attach
        // their numeric IDs to new sessions (including launches first
        // dispatched after approval during recovery).
        let lost = records
            .iter()
            .filter(|r| r.run_id == spec.run_id)
            .filter_map(|r| match &r.payload {
                AgentSessionEvent::EffectUncertaintyCommitted { effect_call_id, .. } => {
                    Some(effect_call_id.clone())
                }
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        for record in records.iter().filter(|r| r.run_id == spec.run_id) {
            let (assistant, tool) = match &record.payload {
                AgentSessionEvent::ToolExchangeCommitted {
                    assistant, tool, ..
                } => (assistant, tool),
                AgentSessionEvent::EffectUncertaintyCommitted { .. } => {
                    self.pending.clear();
                    continue;
                }
                _ => continue,
            };
            for item in &assistant.content {
                let ModelContent::ToolCall {
                    call_id,
                    name,
                    arguments,
                    ..
                } = item
                else {
                    continue;
                };
                let id = match name.as_str() {
                    "exec_command" => EXEC_COMMAND_ID,
                    "write_stdin" => WRITE_STDIN_ID,
                    "file_edit" if !self.metadata_only => FILE_EDIT_ID,
                    "file_write" if !self.metadata_only => FILE_WRITE_ID,
                    "apply_patch" if !self.metadata_only => APPLY_PATCH_ID,
                    _ => continue,
                };
                let key =
                    ToolEffectKey::new(spec.run_id.clone(), ToolCallId::new(call_id.as_str()));
                // A preflight rejection has no durable effect. Respect
                // only the error bit, never model-visible status fields.
                if tool.content.iter().any(|item| matches!(item, ModelContent::ToolResult {call_id:id, is_error:true, ..} if id == call_id)) {
                    if id == WRITE_STDIN_ID {
                        if let Some(session) = arguments["session_id"].as_u64() {
                            self.interrupted_poll(session);
                        }
                    }
                    continue;
                }
                let Ok(Some(effect)) = tools.runtime.inspect_effect(&key).await else {
                    return false;
                };
                let invocation = &effect.prepared.invocation;
                let ToolEffectPhase::Committed { outcome, .. } = &effect.phase else {
                    return false;
                };
                if effect.key != key
                    || invocation.call_id != key.call_id
                    || invocation.run_id != key.run_id
                    || invocation.tool_id.as_str() != id
                    || invocation.arguments != *arguments
                    || !matches!(outcome, ToolOutcome::Completed { .. })
                {
                    return false;
                }
                if lost.contains(&key.call_id) {
                    self.seen.insert(key.call_id);
                    if id == EXEC_COMMAND_ID
                        && CommandLaunch::parse(arguments)
                            .is_ok_and(|launch| !launch.tty && !launch.stdin_open)
                    {
                        self.lost = true;
                    }
                    continue;
                }
                self.observe(tools.runtime.as_ref(), invocation, outcome)
                    .await;
            }
        }
        true
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use orchestral_core::tool_protocol::{
        HostApprovalVerifier, HostToolPolicy, InMemoryApprovalCapabilityStore, ToolId,
        ToolPolicyBounds,
    };
    use serde_json::{json, Value};

    const START: &str = "running 0 te";
    const END: &str = "sts\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n";

    pub(in crate::generic_agent) fn runtime() -> impl AgentToolRuntime {
        crate::GuardedToolRuntime::new(
            HostToolPolicy {
                bounds: ToolPolicyBounds::default(),
            },
            HostApprovalVerifier::new(
                b"0123456789abcdef0123456789abcdef",
                InMemoryApprovalCapabilityStore::default(),
            )
            .unwrap(),
        )
        .unwrap()
    }

    pub(in crate::generic_agent) fn call(id: &str, tool: &str, arguments: Value) -> ToolInvocation {
        ToolInvocation {
            call_id: ToolCallId::new(id),
            run_id: RunId::new("run"),
            tool_id: ToolId::new(tool),
            arguments,
        }
    }

    pub(in crate::generic_agent) fn result(
        text: &str,
        session: Option<u64>,
        truncated: bool,
    ) -> ToolOutcome {
        ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":session.is_some(), "exit_code":session.is_none().then_some(0),
                "session_id":session, "stdout":text, "stderr":"",
                "dropped_bytes":0, "truncated":truncated
            })),
        }
    }

    fn list_identity(cmd: &str) -> Digest {
        TestCommand {
            cmd: cmd.into(),
            workdir: None,
            escalated: false,
        }
        .identity()
    }

    #[tokio::test]
    async fn empty_selection_outlives_receipt_ids_but_not_a_matching_retry() {
        let rt = runtime();
        let cmd = "cargo test example";
        let check = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let empty = result("running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.00s\n", None, false);
        let pass = result("running 1 test\ntest example ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n", None, false);
        let mut first = CommandEvidence::default();
        first.observe(&rt, &check("pass"), &pass).await;
        first.observe(&rt, &check("empty"), &empty).await;
        let history = first.history();
        assert!(history.fresh.is_empty());
        assert_eq!(history.incomplete, BTreeSet::from([list_identity(cmd)]));
        let mut resumed = CommandEvidence::continuing(history);
        assert!(resumed.needs_review() && !resumed.reserve_review_step());
        assert!(resumed.empty_reports().is_empty());
        assert!(!resumed.has_prior_failure());
        for (id, args) in [
            ("empty", json!({"cmd":"cargo test other"})),
            ("dir", json!({"cmd":cmd, "workdir":"other"})),
            (
                "host",
                json!({"cmd":cmd, "sandbox_permissions":"require_escalated"}),
            ),
        ] {
            resumed
                .observe(&rt, &call(id, EXEC_COMMAND_ID, args), &pass)
                .await;
            assert!(resumed.has_prior_incomplete());
        }
        resumed
            .observe(&rt, &check("silent"), &result("", None, false))
            .await;
        resumed
            .observe(
                &rt,
                &check("cut"),
                &result("test example ... ok", None, true),
            )
            .await;
        assert!(resumed.history().incomplete.contains(&list_identity(cmd)));
        resumed.observe(&rt, &check("retry"), &pass).await;
        assert!(!resumed.needs_review());
        assert!(resumed.history().incomplete.is_empty());
        assert!(resumed.history().fresh.contains(&list_identity(cmd)));
    }

    #[tokio::test]
    async fn missing_exact_target_survives_an_edit_and_poll_until_a_complete_retry() {
        let rt = runtime();
        let cmd = "./suite --exact alpha beta";
        let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let mut evidence = CommandEvidence::default();
        evidence
            .observe(
                &rt,
                &run("start"),
                &result("running 1 test\ntest alpha ... ok\n", Some(32), false),
            )
            .await;
        evidence.observe(&rt, &call("finish",WRITE_STDIN_ID,json!({"session_id":32})), &result("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.00s\n",None,false)).await;
        assert!(evidence.has_partial_selection() && evidence.reserve_review_step());
        assert_eq!(
            evidence.ambiguous_reports(),
            BTreeSet::from([ModelToolCallId::new("finish")])
        );
        assert!(evidence.empty_reports().is_empty());
        evidence.edited();
        assert!(evidence.history().fresh.is_empty() && evidence.history().stale.is_empty());
        let mut next = CommandEvidence::continuing(evidence.history());
        assert!(next.needs_review() && next.has_prior_incomplete());
        let one = result("running 1 test\ntest beta ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.00s\n", None, false);
        next.observe(
            &rt,
            &call(
                "start",
                EXEC_COMMAND_ID,
                json!({"cmd":"./suite --exact beta"}),
            ),
            &one,
        )
        .await;
        assert!(next.needs_review());
        let diagnostic = result("running 1 test\ntest alpha ... diagnostic\nok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.00s\n", None, false);
        next.observe(&rt, &run("noisy"), &diagnostic).await;
        assert!(next.has_prior_incomplete() && !next.history().fresh.contains(&list_identity(cmd)));
        let mut next = CommandEvidence::continuing(next.history());
        let both = result("running 2 tests\ntest alpha ... ok\ntest beta ... ok\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n", None, false);
        let retry = call(
            "fmt",
            EXEC_COMMAND_ID,
            json!({"cmd":format!("cargo fmt --all && {cmd}")}),
        );
        evidence.observe(&rt, &retry, &both).await;
        assert!(evidence.supplemental.is_some());
        assert!(evidence.history().incomplete.contains(&list_identity(cmd)));
        next.observe(&rt, &run("full"), &both).await;
        assert!(!next.needs_review());
        assert!(next.history().fresh.contains(&list_identity(cmd)));
    }

    #[tokio::test]
    async fn a_late_poll_cannot_clear_a_newer_empty_selection() {
        let rt = runtime();
        let check = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":"cargo test target"}));
        let pass = result("running 1 test\ntest target ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n", None, false);
        let empty = result("running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.00s\n", None, false);
        let mut evidence = CommandEvidence::default();
        evidence
            .observe(&rt, &check("early"), &result("", Some(61), false))
            .await;
        evidence.observe(&rt, &check("newer"), &empty).await;
        evidence
            .observe(
                &rt,
                &call("poll", WRITE_STDIN_ID, json!({"session_id":61})),
                &pass,
            )
            .await;
        assert_eq!(evidence.history().incomplete.len(), 1);
        evidence.observe(&rt, &check("retry"), &pass).await;
        assert!(evidence.history().incomplete.is_empty());
        assert!(evidence.needs_review() && evidence.reserve_review_step());
        assert!(!CommandEvidence::continuing(evidence.history()).needs_review());
    }

    #[tokio::test]
    async fn successful_test_before_edit_requires_review_until_repeated() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":"cargo test -p lib"}));
        let pass = result("running 1 test\ntest a ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n", None, false);
        evidence.observe(&rt, &run("original"), &pass).await;
        assert!(!evidence.needs_review());
        let edit = call("edit", "orchestral/file_edit/v1", json!({}));
        evidence.observe(&rt, &edit, &result("", None, false)).await;
        assert!(evidence.needs_review());
        assert!(evidence.empty_reports().is_empty());
        evidence.observe(&rt, &run("retry"), &pass).await;
        assert!(!evidence.needs_review());
        // A replayed edit is not a new write.
        evidence.observe(&rt, &edit, &result("", None, false)).await;
        assert!(!evidence.needs_review());
    }

    #[tokio::test]
    async fn later_writes_invalidate_the_whole_successful_test_list_only() {
        let rt = runtime();
        let pass = result("1 passed", None, false);
        for cmd in [
            "git diff --check && pytest -q",
            "pytest -q && git diff --check",
        ] {
            let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
            let mut first = CommandEvidence::default();
            first.observe(&rt, &run("green"), &pass).await;
            assert!(!first.needs_review());
            let key = list_identity(cmd);
            let history = first.history();
            assert_eq!(history.fresh, BTreeSet::from([key.clone()]));
            let mut resumed = CommandEvidence::continuing(history);
            for (checks, inherited) in [(&mut first, false), (&mut resumed, true)] {
                checks
                    .observe(&rt, &call("write", FILE_EDIT_ID, json!({})), &pass)
                    .await;
                assert!(checks.needs_review());
                assert_eq!(checks.has_prior_stale(), inherited);
                assert_eq!(checks.stale_reports().len(), usize::from(!inherited));
                assert_eq!(checks.history().stale, BTreeSet::from([key.clone()]));
                for (id, args) in [
                    ("member", json!({"cmd":"pytest -q"})),
                    ("cwd", json!({"cmd":cmd,"workdir":"sub"})),
                    (
                        "grant",
                        json!({"cmd":cmd,"sandbox_permissions":"require_escalated"}),
                    ),
                ] {
                    checks
                        .observe(&rt, &call(id, EXEC_COMMAND_ID, args), &pass)
                        .await;
                    assert!(checks.needs_review());
                }
                checks
                    .observe(&rt, &run("cut"), &result("1 pass", None, true))
                    .await;
                assert!(checks.needs_review());
                checks.observe(&rt, &run("exact"), &pass).await;
                assert!(!checks.needs_review());
            }
        }
    }

    #[tokio::test]
    async fn partial_recheck_changes_the_hint_without_settling_the_old_command() {
        let rt = runtime();
        let pass = result("1 passed", None, false);
        let mut evidence = CommandEvidence::default();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd": cmd}));
        let all = "pytest -q && git diff --check";
        evidence.observe(&rt, &run("initial", all), &pass).await;
        assert_eq!(evidence.history().recheck_notice(false), None);
        evidence
            .observe(&rt, &call("write", FILE_EDIT_ID, json!({})), &pass)
            .await;
        let stale = evidence.history().recheck_notice(false).unwrap();
        assert_eq!(TestHistory::default().recheck_notice(true), Some(stale));
        evidence
            .observe(&rt, &run("cut", "pytest -q"), &result("1 pa", None, true))
            .await;
        assert_eq!(evidence.history().recheck_notice(false), Some(stale));
        evidence
            .observe(&rt, &run("suite", "pytest -q"), &pass)
            .await;
        let history = evidence.history();
        assert_eq!(history.stale, BTreeSet::from([list_identity(all)]));
        let mixed = history.recheck_notice(false).unwrap();
        assert_ne!(mixed, stale);
        assert!(mixed.contains("Avoid redundant runs"));
        assert!(mixed.contains("Honor requested repeats"));
        assert!(evidence.needs_review());
        let mut resumed = CommandEvidence::continuing(history);
        assert_eq!(resumed.history().recheck_notice(false), Some(mixed));
        assert!(resumed.needs_review());
        resumed
            .observe(&rt, &call("write2", FILE_EDIT_ID, json!({})), &pass)
            .await;
        assert_eq!(resumed.history().recheck_notice(false), Some(stale));
        evidence.observe(&rt, &run("all", all), &pass).await;
        assert_eq!(evidence.history().recheck_notice(false), None);
        assert!(!evidence.needs_review());
    }

    #[tokio::test]
    async fn successful_list_polled_after_an_edit_still_predates_the_change() {
        let rt = runtime();
        let mut checks = CommandEvidence::default();
        let cmd = "cargo fmt --check && cargo test --lib";
        let run = call("start", EXEC_COMMAND_ID, json!({"cmd":cmd}));
        checks
            .observe(&rt, &run, &result("", Some(55), false))
            .await;
        checks.edited();
        let poll = call("end", WRITE_STDIN_ID, json!({"session_id":55,"chars":""}));
        checks
            .observe(&rt, &poll, &result("1 passed", None, false))
            .await;
        assert!(checks.needs_review() && !checks.unsettled());
        assert_eq!(
            checks.stale_reports(),
            &BTreeSet::from([ModelToolCallId::new("end")])
        );
        assert_eq!(checks.history().stale.len(), 1);
        assert!(checks.history().fresh.is_empty());
    }

    #[tokio::test]
    async fn ambiguous_list_never_supersedes_a_test_started_before_an_edit() {
        let rt = runtime();
        let cmd = "git diff --check && cargo test missing && echo done";
        let launch = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let poll = call("end", WRITE_STDIN_ID, json!({"session_id":42,"chars":""}));
        let empty = result(
            "running 0 tests
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s
done
",
            None,
            false,
        );
        let pass = result("1 passed", None, false);
        for poll_first in [false, true] {
            let mut checks = CommandEvidence::default();
            checks
                .observe(&rt, &launch("start"), &result("", Some(42), false))
                .await;
            checks.edited();
            if poll_first {
                checks.observe(&rt, &poll, &pass).await;
            }
            checks.observe(&rt, &launch("ambiguous"), &empty).await;
            if !poll_first {
                checks.observe(&rt, &poll, &pass).await;
            }
            assert_eq!(checks.ambiguous_reports().len(), 1);
            assert_eq!(checks.stale_reports().len(), 1);
            let mut later = CommandEvidence::continuing(checks.history());
            assert!(later.has_prior_stale());
            later.observe(&rt, &launch("exact"), &pass).await;
            assert!(!later.needs_review());
        }
    }

    #[tokio::test]
    async fn polling_order_cannot_hide_the_fresh_retest_of_a_stale_list() {
        let rt = runtime();
        let cmd = "pytest -q && git diff --check";
        let launch = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let poll = call(
            "old-end",
            WRITE_STDIN_ID,
            json!({"session_id":18,"chars":""}),
        );
        let pass = result("1 passed", None, false);
        for poll_first in [false, true] {
            let mut checks = CommandEvidence::default();
            checks
                .observe(&rt, &launch("old"), &result("", Some(18), false))
                .await;
            checks.edited();
            if poll_first {
                checks.observe(&rt, &poll, &pass).await;
            }
            checks.observe(&rt, &launch("fresh"), &pass).await;
            if !poll_first {
                checks.observe(&rt, &poll, &pass).await;
            }
            assert!(!checks.needs_review());
            assert_eq!(checks.history().fresh, BTreeSet::from([list_identity(cmd)]));
            let current = checks.tests().iter().find(|r| !r.stale).unwrap();
            assert_eq!(current.call.as_str(), "fresh");
            assert_eq!(current.kind, ReceiptKind::List);
        }
    }

    #[tokio::test]
    async fn invalidate_prior_zero_exits_only_after_successful_edits() {
        let rt = runtime();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let pass = result("1 passed", None, false);
        let mut first = CommandEvidence::default();
        first.observe(&rt, &run("a", "cargo test a"), &pass).await;
        first.observe(&rt, &run("b", "cargo test b"), &pass).await;
        first
            .observe(&rt, &run("c", "cargo test c"), &result("", None, true))
            .await;
        first
            .observe(
                &rt,
                &run("d", "cargo test d"),
                &result(&format!("{START}{END}"), None, false),
            )
            .await;
        let history = first.history();
        assert_eq!(history.fresh.len(), 2);
        assert_eq!(
            history.incomplete,
            BTreeSet::from([list_identity("cargo test d")])
        );
        let mut next = CommandEvidence::continuing(history);
        assert!(next.needs_review() && !next.has_prior_stale());
        next.observe(&rt, &run("a", "cargo test a"), &pass).await;
        assert!(next.has_prior_incomplete() && !next.has_prior_stale());
        next.observe(&rt, &call("patch", APPLY_PATCH_ID, json!({})), &pass)
            .await;
        assert!(next.history().fresh.is_empty());
        assert_eq!(next.history().stale.len(), 2);
        assert_eq!(next.stale_reports().len(), 1);
        assert!(next.has_prior_stale());
        next.observe(&rt, &run("retry", "cargo test b"), &pass)
            .await;
        assert!(!next.has_prior_stale());
        assert!(next.needs_review());
        next.observe(&rt, &run("again", "cargo test a"), &pass)
            .await;
        assert!(!next.has_prior_stale() && next.stale_reports().is_empty());
        assert!(next.needs_review() && next.has_prior_incomplete());
        assert_eq!(next.history().fresh.len(), 2);
        next.observe(&rt, &run("matched", "cargo test d"), &pass)
            .await;
        assert!(!next.needs_review());
    }

    #[tokio::test]
    async fn default_and_explicit_current_directory_share_test_identity() {
        let rt = runtime();
        let pass = result("1 passed", None, false);
        let default = call("a", EXEC_COMMAND_ID, json!({"cmd":"pytest"}));
        let dot = call("b", EXEC_COMMAND_ID, json!({"cmd":"pytest","workdir":"."}));
        for (original, retry) in [(&default, &dot), (&dot, &default)] {
            let mut first = CommandEvidence::default();
            first.observe(&rt, original, &pass).await;
            first
                .observe(&rt, &call("edit", FILE_WRITE_ID, json!({})), &pass)
                .await;
            let mut next = CommandEvidence::continuing(first.history());
            assert!(next.needs_review());
            next.observe(&rt, retry, &pass).await;
            assert!(!next.needs_review());
            first.observe(&rt, retry, &pass).await;
            assert!(!first.needs_review());
        }
    }

    #[tokio::test]
    async fn previous_test_identity_requires_a_complete_matching_fresh_exit() {
        let rt = runtime();
        let mut first = CommandEvidence::default();
        let check = |id| {
            call(
                id,
                EXEC_COMMAND_ID,
                json!({"cmd":"pytest -q","workdir":"lib"}),
            )
        };
        let pass = result("1 passed", None, false);
        first.observe(&rt, &check("reused"), &pass).await;
        first
            .observe(&rt, &call("edit", FILE_EDIT_ID, json!({})), &pass)
            .await;
        let history = first.history();
        let keys = history.stale.clone();
        assert_eq!(keys.len(), 1);

        let mut next = CommandEvidence::continuing(history.clone());
        assert!(next.tests().is_empty());
        assert!(next.stale_reports().is_empty());
        assert!(next.needs_review());
        assert!(!next.unsettled());
        assert!(draft_review::issue(&next).starts_with("verification_stale:"));
        for (id, args) in [
            ("reused", json!({"cmd":"pytest -q","workdir":"other"})),
            (
                "elevated",
                json!({"cmd":"pytest -q","workdir":"lib","sandbox_permissions":"require_escalated"}),
            ),
            ("different", json!({"cmd":"pytest","workdir":"lib"})),
        ] {
            next.observe(&rt, &call(id, EXEC_COMMAND_ID, args), &pass)
                .await;
            assert_eq!(next.history().stale, keys);
        }
        next.observe(&rt, &check("truncated"), &result("1 passed", None, true))
            .await;
        next.observe(&rt, &check("early"), &result("", Some(7), false))
            .await;
        next.observe(&rt, &call("write", FILE_WRITE_ID, json!({})), &pass)
            .await;
        next.observe(
            &rt,
            &call("late", WRITE_STDIN_ID, json!({"session_id":7})),
            &pass,
        )
        .await;
        assert!(next.has_prior_stale());
        assert!(next.history().stale.is_superset(&keys));
        // Only the selected suite moves back to fresh. Siblings are unresolved.
        next.observe(&rt, &check("verified"), &pass).await;
        assert!(!next.has_prior_stale());
        assert!(next.history().stale.is_disjoint(&keys));
        assert!(next.needs_review());

        // In a different Run reusing the same call ID must not deduplicate
        // a fresh command, nor attach a prior tool's output.
        let mut clean = CommandEvidence::continuing(history);
        clean.observe(&rt, &check("reused"), &pass).await;
        assert!(!clean.needs_review());
        assert!(clean.history().stale.is_empty());
    }

    #[tokio::test]
    async fn stale_receipts_follow_launch_order_not_poll_order() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":"pytest -q"}));
        let poll = |id, session: u64| call(id, WRITE_STDIN_ID, json!({"session_id":session}));
        let pass = result("1 passed in 0.01s", None, false);
        for (launch, session) in [("first-run", 1), ("last-run", 2)] {
            evidence
                .observe(&rt, &run(launch), &result("", Some(session), false))
                .await;
        }
        let edit = call("edit", FILE_WRITE_ID, json!({}));
        evidence.observe(&rt, &edit, &result("", None, false)).await;
        evidence
            .observe(
                &rt,
                &poll("denied", 1),
                &ToolOutcome::Rejected {
                    code: "denied".into(),
                    message: "denied".into(),
                },
            )
            .await;
        evidence.observe(&rt, &poll("first", 1), &pass).await;
        assert!(evidence.needs_review());
        evidence.observe(&rt, &run("new"), &pass).await;
        assert!(!evidence.needs_review());
        evidence.observe(&rt, &poll("last", 2), &pass).await;
        assert!(!evidence.needs_review());
        assert!(!evidence.unsettled());
        assert_eq!(
            evidence.tests().iter().map(|r| r.stale).collect::<Vec<_>>(),
            [true, false, true]
        );
    }

    #[tokio::test]
    async fn different_command_directory_or_permissions_cannot_refresh_a_result() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let original = json!({"cmd":"node --test","workdir":"lib"});
        let pass = result("", None, false);
        evidence
            .observe(&rt, &call("old", EXEC_COMMAND_ID, original.clone()), &pass)
            .await;
        evidence
            .observe(
                &rt,
                &call("denied", APPLY_PATCH_ID, json!({})),
                &ToolOutcome::Rejected {
                    code: "conflict".into(),
                    message: "conflict".into(),
                },
            )
            .await;
        assert!(!evidence.needs_review());
        evidence
            .observe(
                &rt,
                &call("edit", APPLY_PATCH_ID, json!({})),
                &result("", None, false),
            )
            .await;
        for (name, args) in [
            ("directory", json!({"cmd":"node --test","workdir":"other"})),
            (
                "filter",
                json!({"cmd":"node --test one.js","workdir":"lib"}),
            ),
            (
                "permission",
                json!({"cmd":"node --test","workdir":"lib","sandbox_permissions":"require_escalated"}),
            ),
        ] {
            evidence
                .observe(&rt, &call(name, EXEC_COMMAND_ID, args), &pass)
                .await;
            assert!(evidence.needs_review());
        }
        evidence
            .observe(
                &rt,
                &call("truncated", EXEC_COMMAND_ID, original.clone()),
                &result("", None, true),
            )
            .await;
        assert!(evidence.needs_review());
        let failed = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":1,"stdout":"","stderr":"failed","dropped_bytes":0,"truncated":false
            })),
        };
        evidence
            .observe(
                &rt,
                &call("failed", EXEC_COMMAND_ID, original.clone()),
                &failed,
            )
            .await;
        assert!(evidence.needs_review());
        evidence
            .observe(&rt, &call("repeat", EXEC_COMMAND_ID, original), &pass)
            .await;
        assert!(!evidence.needs_review());
    }

    const FOCUS: &str = "python3 -B -m unittest -v test_items.Items.test_add";
    const SUITE: &str = "python3 -B -m unittest -v test_items";
    const ONE_FAILED: &str = concat!(
        "test_add (test_items.Items.test_add) ... FAIL\n\n",
        "======================================================================\n",
        "FAIL: test_add (test_items.Items.test_add)\n",
        "----------------------------------------------------------------------\n",
        "Traceback (most recent call last):\n",
        "  File \"test_items.py\", line 4, in test_add\n    self.assertTrue(False)\n",
        "AssertionError: False is not true\n\n",
        "----------------------------------------------------------------------\n",
        "Ran 1 test in 0.001s\n\nFAILED (failures=1)\n",
    );
    const BOTH_PASSED: &str = concat!(
        "test_add (test_items.Items.test_add) ... ok\n",
        "test_remove (test_items.Items.test_remove) ... ok\n\n",
        "----------------------------------------------------------------------\n",
        "Ran 2 tests in 0.001s\n\nOK\n",
    );

    fn report(exit: i64, stderr: &str, truncated: bool) -> ToolOutcome {
        ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false, "exit_code":exit, "stdout":"", "stderr":stderr,
                "dropped_bytes":0, "truncated":truncated
            })),
        }
    }

    const GROUP: &str = "cargo test -p counters limits";
    const PACKAGE: &str = "cargo test -p counters";
    const MAIN_LOG: &str = "    Finished `test` profile [unoptimized] target(s) in 0.14s\n     Running unittests src/main.rs (target/debug/deps/counters-0123456789abcdef)\n";
    const SELECTED: &str = "running 2 tests\ntest limits::low ... ok\ntest limits::high ... ok\n\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n";
    const COMPLETE: &str = "running 3 tests\ntest limits::high ... ok\ntest other ... ok\ntest limits::low ... ok\n\ntest result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.04s\n";

    fn cargo_pass(stdout: &str, stderr: &str, truncated: bool) -> ToolOutcome {
        ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false, "exit_code":0, "stdout":stdout, "stderr":stderr,
                "dropped_bytes":0, "truncated":truncated
            })),
        }
    }

    fn single_failure() -> ToolOutcome {
        let stdout = "\nrunning 1 test\ntest limits::low ... FAILED\n\nfailures:\n\n---- limits::low stdout ----\n\nthread 'limits::low' (321) panicked at src/limits.rs:42:9:\nassertion `left == right` failed\n  left: 1\n right: 2\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace\n\n\nfailures:\n    limits::low\n\ntest result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.00s\n\n";
        ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false, "exit_code":101,"stdout":stdout, "stderr":format!("{MAIN_LOG}error: test failed, to rerun pass `-p counters --bin counters`\n"),
                "dropped_bytes":0,"truncated":false
            })),
        }
    }

    async fn after_retry(
        command: Value,
        edit: &str,
        args: Value,
        path: &str,
        removed: Value,
    ) -> CommandEvidence {
        let rt = runtime();
        let mut reports = CommandEvidence::default();
        reports
            .observe(
                &rt,
                &call("red", EXEC_COMMAND_ID, command.clone()),
                &single_failure(),
            )
            .await;
        assert!(reports.needs_review());
        let mutation = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({"changed_files":1,"changes":[
                {"operation":"update","path":path,"bytes":200,"removed_lines":removed}
            ]})),
        };
        reports
            .observe(&rt, &call("update", edit, args), &mutation)
            .await;
        let stdout = "\nrunning 1 test\ntest limits::low ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.00s\n\n";
        reports
            .observe(
                &rt,
                &call("green", EXEC_COMMAND_ID, command),
                &cargo_pass(stdout, MAIN_LOG, false),
            )
            .await;
        assert!(reports.failed_reports().is_empty());
        assert!(reports.stale_reports().is_empty());
        reports
    }

    #[tokio::test]
    async fn no_op_edit_preserves_failure_location_for_next_actual_change() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let command = json!({"cmd":"cargo test -p counters low"});
        let edit = |id| call(id, FILE_EDIT_ID, json!({"path":"src/limits.rs"}));
        let updates = |changes: Vec<Value>| ToolOutcome::Completed {
            output: ToolOutput::inline(
                json!({"workspace":"/project","changed_files":changes.len(),"changes":changes}),
            ),
        };
        evidence
            .observe(
                &rt,
                &call("red", EXEC_COMMAND_ID, command),
                &single_failure(),
            )
            .await;
        evidence.observe(&rt, &edit("same"), &updates(vec![])).await;
        assert!(!evidence.tests()[0].stale);
        evidence.observe(&rt,&edit("actual"),&updates(vec![
            json!({"operation":"update","path":"src/limits.rs","bytes":42,"removed_lines":[42]})
        ])).await;
        assert!(evidence.has_changed_failure_site());
        assert_eq!(
            evidence.trace_failures(),
            BTreeSet::from([ModelToolCallId::new("red")])
        );
        assert!(evidence.ambiguous_reports().is_empty());
    }

    #[tokio::test]
    async fn same_named_success_after_replacing_failure_site_needs_review() {
        let check = json!({"cmd":"cargo test -p counters low"});
        for tool in [APPLY_PATCH_ID, FILE_EDIT_ID] {
            let reports = after_retry(
                check.clone(),
                tool,
                json!({}),
                "src/limits.rs",
                json!([2, 42, 45]),
            )
            .await;
            assert!(reports.needs_review(), "{tool}");
            assert!(reports.reserve_review_step());
            assert_eq!(
                reports.ambiguous_reports(),
                BTreeSet::from([ModelToolCallId::new("red")])
            );
            assert!(!reports.history().needs_review());
        }
    }

    #[tokio::test]
    async fn unrelated_edits_and_other_scopes_keep_the_direct_pass_path() {
        let check = json!({"cmd":"cargo test -p counters low"});
        for (cmd, args, path, removed) in [
            (check.clone(), json!({}), "src/limits.rs", json!([41, 43])),
            (check.clone(), json!({}), "src/other.rs", json!([42])),
            (check.clone(), json!({}), "src/limits.rs", Value::Null),
            (
                json!({"cmd":"cargo test -p counters low","workdir":"sub"}),
                json!({}),
                "src/limits.rs",
                json!([42]),
            ),
            (
                check.clone(),
                json!({"workspace":"/other"}),
                "src/limits.rs",
                json!([42]),
            ),
        ] {
            let reports = after_retry(cmd, FILE_EDIT_ID, args, path, removed).await;
            assert!(!reports.needs_review(), "{path}");
            assert!(!reports.reserve_review_step());
        }
    }

    #[tokio::test]
    async fn same_command_must_still_cover_the_original_passing_cases_after_edits() {
        let rt = runtime();
        let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":SUITE}));
        let pass = report(0, BOTH_PASSED, false);
        let other = BOTH_PASSED.replace("test_add", "test_added");
        let fewer = BOTH_PASSED
            .lines()
            .skip(1)
            .collect::<Vec<_>>()
            .join("\n")
            .replace("Ran 2 tests", "Ran 1 test")
            + "\n";
        for output in [other.as_str(), fewer.as_str(), ""] {
            let mut evidence = CommandEvidence::default();
            evidence.observe(&rt, &run("before"), &pass).await;
            evidence.edited();
            evidence
                .observe(&rt, &run("after"), &report(0, output, false))
                .await;
            assert!(evidence.needs_review(), "{output}");
            assert!(evidence.failed_reports().is_empty());
            assert_eq!(
                evidence.stale_reports(),
                &BTreeSet::from([ModelToolCallId::new("before")])
            );
            assert_eq!(
                evidence.history().stale,
                BTreeSet::from([list_identity(SUITE)])
            );
            assert!(evidence.history().fresh.is_empty());
            evidence.observe(&rt, &run("restored"), &pass).await;
            assert!(!evidence.needs_review());
        }
    }

    #[tokio::test]
    async fn a_same_command_recheck_may_add_cases_but_not_replace_them_in_either_poll_order() {
        let rt = runtime();
        let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":PACKAGE}));
        let initial = cargo_pass(COMPLETE, MAIN_LOG, false);
        let more = COMPLETE
            .replace("running 3", "running 4")
            .replace("3 passed", "4 passed")
            .replace("test other", "test extra ... ok\ntest other");
        let reorder = COMPLETE
            .replace("limits::high", "temp")
            .replace("limits::low", "limits::high")
            .replace("temp", "limits::low");
        let substitute = COMPLETE.replace("limits::high", "limits::sibling");
        for late in [true, false] {
            for (log, review) in [(&substitute, true), (&more, false), (&reorder, false)] {
                let mut evidence = CommandEvidence::default();
                let poll = call("old", WRITE_STDIN_ID, json!({"session_id":17}));
                evidence
                    .observe(&rt, &run("start"), &result("", Some(17), false))
                    .await;
                if !late {
                    evidence.observe(&rt, &poll, &initial).await;
                }
                evidence.edited();
                evidence
                    .observe(&rt, &run("fresh"), &cargo_pass(log, MAIN_LOG, false))
                    .await;
                if late {
                    evidence.observe(&rt, &poll, &initial).await;
                }
                assert!(!evidence.unsettled());
                assert_eq!(evidence.needs_review(), review, "late={late} {log}");
                assert_eq!(evidence.stale_reports().len(), usize::from(review));
                evidence.observe(&rt, &run("restored"), &initial).await;
                assert!(!evidence.needs_review());
            }
        }
    }

    #[tokio::test]
    async fn oversized_selections_require_an_exact_recheck_instead_of_partial_coverage() {
        let rt = runtime();
        let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":PACKAGE}));
        let suite = |n| {
            let mut body = format!("running {n} tests\n");
            for i in 0..n {
                body.push_str(&format!("test numbers::case_{i} ... ok\n"));
            }
            body.push_str(&format!("\ntest result: ok. {n} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n"));
            cargo_pass(&body, MAIN_LOG, false)
        };
        for (count, retained) in [(256, 256), (257, 0)] {
            let mut evidence = CommandEvidence::default();
            let pass = suite(count);
            evidence.observe(&rt, &run("old"), &pass).await;
            assert!(evidence.tests()[0].named.is_some());
            assert_eq!(evidence.tests()[0].selected_cases.len(), retained);
            let mut next = CommandEvidence::continuing(evidence.history());
            for scope in [&mut evidence, &mut next] {
                scope.edited();
                scope.observe(&rt, &run("fewer"), &suite(count - 1)).await;
                assert!(scope.needs_review());
                scope.observe(&rt, &run("same"), &pass).await;
                assert!(!scope.needs_review());
            }
        }
    }

    #[tokio::test]
    async fn package_refreshes_the_entire_previous_selection_after_an_edit() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        evidence
            .observe(
                &rt,
                &call("first", EXEC_COMMAND_ID, json!({"cmd":GROUP})),
                &cargo_pass(SELECTED, MAIN_LOG, false),
            )
            .await;
        evidence.edited();
        assert!(evidence.needs_review());
        let log =
            format!("{MAIN_LOG}archiver: Cannot preserve metadata: Operation not permitted\n");
        evidence
            .observe(
                &rt,
                &call("all", EXEC_COMMAND_ID, json!({"cmd":PACKAGE})),
                &cargo_pass(COMPLETE, &log, false),
            )
            .await;
        assert!(!evidence.needs_review());
        assert!(evidence.history().stale.is_empty());
        evidence.edited();
        assert!(evidence.needs_review());
    }

    #[tokio::test]
    async fn package_refresh_requires_the_same_cases_executable_and_scope() {
        let rt = runtime();
        let first = call("first", EXEC_COMMAND_ID, json!({"cmd":GROUP}));
        let all = json!({"cmd":PACKAGE});
        for (args, output) in [
            (
                all.clone(),
                cargo_pass(
                    &COMPLETE.replace("limits::high", "renamed"),
                    MAIN_LOG,
                    false,
                ),
            ),
            (
                all.clone(),
                cargo_pass(&COMPLETE.replace("other", "limits::extra"), MAIN_LOG, false),
            ),
            (
                all.clone(),
                cargo_pass(&COMPLETE.replace("other", "limits::low"), MAIN_LOG, false),
            ),
            (
                all.clone(),
                cargo_pass(
                    &COMPLETE.replace("0 filtered", "1 filtered"),
                    MAIN_LOG,
                    false,
                ),
            ),
            (
                all.clone(),
                cargo_pass(COMPLETE, &MAIN_LOG.replace("main.rs", "lib.rs"), false),
            ),
            (
                all.clone(),
                cargo_pass(COMPLETE, &MAIN_LOG.replace("abcd", "abba"), false),
            ),
            (
                all.clone(),
                cargo_pass(COMPLETE, &format!("{MAIN_LOG}unknown\n"), false),
            ),
            (
                all.clone(),
                cargo_pass(
                    COMPLETE,
                    &format!("{MAIN_LOG}error: Cannot start: Operation not permitted\n"),
                    false,
                ),
            ),
            (
                all.clone(),
                cargo_pass(
                    COMPLETE,
                    &format!("{MAIN_LOG}FAIL: test failed: Operation not permitted\n"),
                    false,
                ),
            ),
            (
                all.clone(),
                cargo_pass(
                    COMPLETE,
                    &format!(
                        "{MAIN_LOG}archiver: Cannot read: Operation not permitted\n{MAIN_LOG}"
                    ),
                    false,
                ),
            ),
            (all.clone(), cargo_pass(COMPLETE, MAIN_LOG, true)),
            (
                json!({"cmd":PACKAGE,"workdir":"sub"}),
                cargo_pass(COMPLETE, MAIN_LOG, false),
            ),
            (
                json!({"cmd":PACKAGE,"sandbox_permissions":"require_escalated"}),
                cargo_pass(COMPLETE, MAIN_LOG, false),
            ),
            (
                json!({"cmd":format!("cargo fmt --check && {PACKAGE}")}),
                cargo_pass(COMPLETE, MAIN_LOG, false),
            ),
            (
                json!({"cmd":"cargo test -p another"}),
                cargo_pass(COMPLETE, MAIN_LOG, false),
            ),
        ] {
            let mut evidence = CommandEvidence::default();
            evidence
                .observe(&rt, &first, &cargo_pass(SELECTED, MAIN_LOG, false))
                .await;
            evidence.edited();
            evidence
                .observe(&rt, &call("all", EXEC_COMMAND_ID, args), &output)
                .await;
            assert!(evidence.stale.contains(&ModelToolCallId::new("first")));
        }
    }

    #[tokio::test]
    async fn package_refresh_cannot_cross_runs_edits_or_clear_a_failure() {
        let rt = runtime();
        let first = call("first", EXEC_COMMAND_ID, json!({"cmd":GROUP}));
        let all = call("all", EXEC_COMMAND_ID, json!({"cmd":PACKAGE}));
        let passed = cargo_pass(COMPLETE, MAIN_LOG, false);
        let mut evidence = CommandEvidence::default();
        evidence
            .observe(&rt, &first, &cargo_pass(SELECTED, MAIN_LOG, false))
            .await;
        evidence
            .observe(&rt, &all, &result("", Some(3), false))
            .await;
        evidence.edited();
        let mut next = CommandEvidence::continuing(evidence.history());
        next.observe(&rt, &all, &passed).await;
        assert!(next.has_prior_stale());
        evidence
            .observe(
                &rt,
                &call("done", WRITE_STDIN_ID, json!({"session_id":3})),
                &passed,
            )
            .await;
        assert!(evidence.stale.contains(&ModelToolCallId::new("first")));

        let mut evidence = CommandEvidence::default();
        let failed = cargo_exit(&[cargo_output("limits", "cap", false)], false);
        evidence
            .observe(
                &rt,
                &call("red", EXEC_COMMAND_ID, json!({"cmd":RED_CASE})),
                &failed,
            )
            .await;
        let (stdout, mut stderr) = cargo_output("limits", "cap", true);
        stderr.push_str("archiver: Cannot preserve metadata: Operation not permitted\n");
        evidence
            .observe(&rt, &all, &cargo_pass(&stdout, &stderr, false))
            .await;
        assert!(evidence
            .failed_reports()
            .contains(&ModelToolCallId::new("red")));
    }

    #[tokio::test]
    async fn checked_prefix_refreshes_only_the_same_prior_passing_command() {
        let rt = runtime();
        let mut first = CommandEvidence::default();
        let pass = cargo_pass(COMPLETE, MAIN_LOG, false);
        let run = |id, args| call(id, EXEC_COMMAND_ID, args);
        first
            .observe(&rt, &run("once", json!({"cmd":PACKAGE})), &pass)
            .await;
        let full = format!("cargo fmt --all -- --check && {PACKAGE}");
        first
            .observe(&rt, &run("again", json!({"cmd":full})), &pass)
            .await;
        let mut next = CommandEvidence::continuing(first.history());
        next.edited();
        assert_eq!(next.history().stale.len(), 2);
        next.observe(
            &rt,
            &run("format-failed", json!({"cmd":full})),
            &report(1, "format mismatch", false),
        )
        .await;
        next.edited();
        for (id, args) in [
            ("cwd", json!({"cmd":full,"workdir":"sub"})),
            (
                "permission",
                json!({"cmd":full,"sandbox_permissions":"require_escalated"}),
            ),
            ("writer", json!({"cmd":format!("cargo fmt && {PACKAGE}")})),
            (
                "tail",
                json!({"cmd":format!("{PACKAGE} && git diff --check")}),
            ),
        ] {
            next.observe(&rt, &run(id, args), &pass).await;
            assert!(next.history().stale.contains(&list_identity(PACKAGE)));
        }
        next.observe(
            &rt,
            &run(
                "other",
                json!({"cmd":format!("git diff --check && {GROUP}")}),
            ),
            &cargo_pass(SELECTED, MAIN_LOG, false),
        )
        .await;
        assert!(next.history().stale.contains(&list_identity(PACKAGE)));
        next.observe(&rt, &run("rechecked", json!({"cmd":full})), &pass)
            .await;
        assert!(!next.needs_review());
        assert!(next.history().stale.is_empty());
        next.edited();
        assert!(next.needs_review());
    }

    #[tokio::test]
    async fn checked_prefix_needs_complete_evidence_and_cannot_resolve_an_inherited_failure() {
        let rt = runtime();
        let direct = call("initial", EXEC_COMMAND_ID, json!({"cmd":PACKAGE}));
        let retry = call(
            "retry",
            EXEC_COMMAND_ID,
            json!({"cmd":format!("git diff --check && {PACKAGE}")}),
        );
        let pass = cargo_pass(COMPLETE, MAIN_LOG, false);
        let mut previous = CommandEvidence::default();
        previous.observe(&rt, &direct, &pass).await;
        for bad in [
            cargo_pass(COMPLETE, MAIN_LOG, true),
            cargo_pass("", "", false),
            cargo_pass("unrecognized\n", MAIN_LOG, false),
        ] {
            let mut next = CommandEvidence::continuing(previous.history());
            next.edited();
            next.observe(&rt, &retry, &bad).await;
            assert!(next.has_prior_stale());
        }
        let mut red = CommandEvidence::default();
        red.observe(&rt, &direct, &report(1, "failure", false))
            .await;
        let mut next = CommandEvidence::continuing(red.history());
        next.observe(&rt, &retry, &pass).await;
        assert!(next.has_prior_failure());
    }

    const RED_CASE: &str = "cargo test -p counters --test limits cap";
    const BOTH_TARGETS: &str =
        "cargo test -p counters --test limits && cargo test -p counters --test storage disk";

    fn cargo_output(target: &str, name: &str, ok: bool) -> (String, String) {
        let mut stderr = format!("    Finished `test` profile [unoptimized] target(s) in 0.31s\n     Running tests/{target}.rs (target/debug/deps/{target}-ccddeeff00112233)\n");
        let stdout = if ok {
            format!("\nrunning 1 test\ntest {name} ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n\n")
        } else {
            stderr.push_str(&format!(
                "error: test failed, to rerun pass `-p counters --test {target}`\n"
            ));
            format!("\nrunning 1 test\ntest {name} ... FAILED\n\nfailures:\n\n---- {name} stdout ----\n\nthread '{name}' panicked at tests/{target}.rs:6:1:\ncheck failed\n\nfailures:\n    {name}\n\ntest result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n\n")
        };
        (stdout, stderr)
    }

    fn cargo_exit(outputs: &[(String, String)], truncated: bool) -> ToolOutcome {
        ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false, "exit_code":101, "stdout":outputs.iter().map(|p|p.0.as_str()).collect::<String>(),
                "stderr":outputs.iter().map(|p|p.1.as_str()).collect::<String>(),
                "dropped_bytes":0, "truncated":truncated
            })),
        }
    }

    #[tokio::test]
    async fn failed_chain_after_named_repair_reserves_review_without_settling_either_failure() {
        let rt = runtime();
        let red = cargo_exit(&[cargo_output("limits", "cap", false)], false);
        let mixed = cargo_exit(
            &[
                cargo_output("limits", "cap", true),
                cargo_output("storage", "disk", false),
            ],
            false,
        );
        let mut evidence = CommandEvidence::default();
        evidence
            .observe(
                &rt,
                &call("case", EXEC_COMMAND_ID, json!({"cmd":RED_CASE})),
                &red,
            )
            .await;
        evidence.edited();
        evidence
            .observe(
                &rt,
                &call("chain", EXEC_COMMAND_ID, json!({"cmd":BOTH_TARGETS})),
                &mixed,
            )
            .await;
        assert!(evidence.reserve_review_step());
        assert!(evidence.needs_review());
        assert_eq!(evidence.failed_reports().len(), 2);
        assert_eq!(
            evidence.trace_failures(),
            BTreeSet::from([ModelToolCallId::new("case")])
        );
        assert_eq!(
            evidence.ambiguous_reports(),
            BTreeSet::from([ModelToolCallId::new("chain")])
        );
        assert_eq!(evidence.history().failed.len(), 2);
        assert!(evidence.history().fresh.is_empty());
        assert!(evidence.covered.is_empty());
        assert!(!CommandEvidence::continuing(evidence.history()).reserve_review_step());
        evidence.outstanding.insert(123);
        assert!(!evidence.reserve_review_step());
        evidence.outstanding.clear();
        assert!(evidence.reserve_review_step());
        evidence.edited();
        assert!(!evidence.reserve_review_step());
        assert_eq!(evidence.failed_reports().len(), 2);
        assert!(evidence.tests().iter().all(|t| t.stale));
        assert!(evidence.stale_reports().is_empty());
    }

    #[tokio::test]
    async fn failed_chain_requires_complete_ordered_evidence_in_one_scope() {
        let rt = runtime();
        let red = cargo_exit(&[cargo_output("limits", "cap", false)], false);
        let launch = |id, args| call(id, EXEC_COMMAND_ID, args);
        let first = launch("red", json!({"cmd":RED_CASE}));
        for (args, truncated, name) in [
            (json!({"cmd":BOTH_TARGETS,"workdir":"client"}), false, "cap"),
            (
                json!({"cmd":BOTH_TARGETS,"sandbox_permissions":"require_escalated"}),
                false,
                "cap",
            ),
            (json!({"cmd":BOTH_TARGETS}), true, "cap"),
            (json!({"cmd":BOTH_TARGETS}), false, "capacity"),
        ] {
            let mut evidence = CommandEvidence::default();
            evidence.observe(&rt, &first, &red).await;
            evidence.edited();
            let output = cargo_exit(
                &[
                    cargo_output("limits", name, true),
                    cargo_output("storage", "disk", false),
                ],
                truncated,
            );
            evidence.observe(&rt, &launch("chain", args), &output).await;
            assert!(evidence.needs_review() && !evidence.reserve_review_step());
            assert!(evidence.ambiguous_reports().is_empty());
            assert_eq!(evidence.trace_failures(), *evidence.failed_reports());
        }

        for timing in ["ordered", "write_after_launch", "failure_after_launch"] {
            let mut evidence = CommandEvidence::default();
            if timing != "failure_after_launch" {
                evidence.observe(&rt, &first, &red).await;
            }
            let (stdout, stderr) = cargo_output("limits", "cap", true);
            let running = ToolOutcome::Completed {
                output: ToolOutput::inline(json!({
                    "alive": true, "session_id": 72, "stdout": stdout, "stderr": stderr,
                    "truncated": false, "dropped_bytes": 0,
                })),
            };
            evidence
                .observe(&rt, &launch("list", json!({"cmd":BOTH_TARGETS})), &running)
                .await;
            for index in 0..18 {
                evidence
                    .observe(
                        &rt,
                        &call(
                            &format!("silent-{index}"),
                            WRITE_STDIN_ID,
                            json!({"session_id":72,"chars":""}),
                        ),
                        &result("", Some(72), false),
                    )
                    .await;
            }
            if timing == "failure_after_launch" {
                evidence.observe(&rt, &first, &red).await;
            }
            if timing == "write_after_launch" {
                evidence.edited();
            }
            assert!(!evidence.reserve_review_step());
            let terminal = cargo_exit(&[cargo_output("storage", "disk", false)], false);
            evidence
                .observe(
                    &rt,
                    &call("end", WRITE_STDIN_ID, json!({"session_id":72,"chars":""})),
                    &terminal,
                )
                .await;
            assert_eq!(
                evidence.reserve_review_step(),
                timing == "ordered",
                "{timing}"
            );
            assert_eq!(
                evidence.tests().last().unwrap().earlier,
                [ModelToolCallId::new("list")]
            );
            assert_eq!(evidence.failed_reports().len(), 2);
            assert_eq!(
                evidence.tests().last().unwrap().stale,
                timing == "write_after_launch"
            );
            assert!(evidence.stale_reports().is_empty());
            evidence
                .observe(&rt, &launch("again", json!({"cmd":RED_CASE})), &red)
                .await;
            assert!(!evidence.reserve_review_step());
        }
    }

    #[tokio::test]
    async fn reserve_review_after_a_verified_repair_and_independent_failure() {
        let rt = runtime();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let fail = report(1, ONE_FAILED, false);
        let pass = report(0, BOTH_PASSED, false);
        let mut evidence = CommandEvidence::default();
        evidence.observe(&rt, &run("red", FOCUS), &fail).await;
        assert!(!evidence.reserve_review_step());
        evidence.edited();
        assert!(!evidence.reserve_review_step());
        evidence.observe(&rt, &run("green", SUITE), &pass).await;
        assert!(!evidence.reserve_review_step());
        let other = "python3 -B -m unittest -v test_other";
        evidence.observe(&rt, &run("blocked", other), &fail).await;
        assert!(evidence.reserve_review_step());
        let next = CommandEvidence::continuing(evidence.history());
        assert!(!next.reserve_review_step());
        evidence.outstanding.insert(42);
        assert!(!evidence.reserve_review_step());
        evidence.outstanding.clear();
        assert!(evidence.reserve_review_step());
        evidence.observe(&rt, &run("retry", other), &pass).await;
        assert!(!evidence.reserve_review_step());
        assert!(!evidence.needs_review());
        evidence.observe(&rt, &run("again", other), &fail).await;
        evidence.edited();
        assert!(!evidence.reserve_review_step());
    }

    #[tokio::test]
    async fn failure_guidance_only_applies_to_unresolved_local_reports() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd": FOCUS}));
        evidence
            .observe(&rt, &run("red"), &report(1, ONE_FAILED, false))
            .await;
        let failed = evidence.history();
        let local = !evidence.failed_reports().is_empty();
        let hint = failed.planning_notice(false, local).unwrap();
        assert!(hint.contains("requested outcome") && hint.contains("diagnosis only"));
        let next = CommandEvidence::continuing(failed.clone());
        assert!(next
            .history()
            .planning_notice(false, !next.failed_reports().is_empty())
            .is_none());
        assert_eq!(
            failed.planning_notice(true, true),
            failed.recheck_notice(true)
        );
        evidence.edited();
        evidence
            .observe(
                &rt,
                &call("suite", EXEC_COMMAND_ID, json!({"cmd": SUITE})),
                &report(0, BOTH_PASSED, false),
            )
            .await;
        assert!(evidence.history().planning_notice(false, true).is_none());
        assert!(!evidence.needs_review());
    }

    fn discovery_failure() -> String {
        ONE_FAILED
            .replacen(
                " ... FAIL\n\n",
                " ... FAIL\ntest_remove (test_items.Items.test_remove) ... ok\n\n",
                1,
            )
            .replace("Ran 1 test", "Ran 2 tests")
    }

    #[tokio::test]
    async fn failed_discovery_cannot_be_repaired_by_removing_a_case() {
        let rt = runtime();
        let failed = report(1, &discovery_failure(), false);
        let other = BOTH_PASSED.replace("test_add", "test_additional");
        let pass = report(0, BOTH_PASSED, false);
        let wrong = report(0, &other, false);
        for cmd in [
            "python3 -B -m unittest -v",
            "python3 -m unittest discover -v",
        ] {
            let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
            let mut first = CommandEvidence::default();
            first.observe(&rt, &run("first"), &failed).await;
            let next = CommandEvidence::continuing(first.history());
            for mut evidence in [first, next] {
                evidence.edited();
                evidence.observe(&rt, &run("wrong"), &wrong).await;
                assert!(evidence.needs_review(), "{cmd}");
                let mut resumed = CommandEvidence::continuing(evidence.history());
                assert!(resumed.has_prior_failure(), "{cmd}");
                for scope in [&mut evidence, &mut resumed] {
                    scope.observe(&rt, &run("restored"), &pass).await;
                    assert!(!scope.needs_review(), "{cmd}");
                }
            }
        }
    }

    #[tokio::test]
    async fn failed_discovery_completed_after_an_edit_keeps_its_original_scope() {
        let rt = runtime();
        let cmd = "python3 -B -m unittest discover -v";
        let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let mut first = CommandEvidence::default();
        first
            .observe(&rt, &run("start"), &result("", Some(21), false))
            .await;
        first.edited();
        let poll = call("end", WRITE_STDIN_ID, json!({"session_id":21,"chars":""}));
        first
            .observe(&rt, &poll, &report(1, &discovery_failure(), false))
            .await;
        let next = CommandEvidence::continuing(first.history());
        let pass = report(0, BOTH_PASSED, false);
        for mut scope in [first, next] {
            for (index, args) in [
                json!({"cmd":"python3 -B -m unittest -v"}),
                json!({"cmd":cmd, "workdir":"other"}),
                json!({"cmd":cmd, "sandbox_permissions":"require_escalated"}),
                json!({"cmd":format!("git diff --check && {cmd}")}),
            ]
            .into_iter()
            .enumerate()
            {
                scope
                    .observe(
                        &rt,
                        &call(&format!("other-{index}"), EXEC_COMMAND_ID, args),
                        &pass,
                    )
                    .await;
                assert!(scope.needs_review());
            }
            let sibling = BOTH_PASSED.replace("test_add", "test_additional");
            scope
                .observe(&rt, &run("sibling"), &report(0, &sibling, false))
                .await;
            assert!(scope.needs_review());
            scope.observe(&rt, &run("retry"), &pass).await;
            assert!(!scope.needs_review());
        }
    }

    #[tokio::test]
    async fn failed_discovery_keeps_new_failures_alongside_earlier_cases() {
        let rt = runtime();
        let run = |id| {
            call(
                id,
                EXEC_COMMAND_ID,
                json!({"cmd":"python3 -m unittest discover -v"}),
            )
        };
        let initial = BOTH_PASSED.replace("test_add", "test_existing");
        let mut first = CommandEvidence::default();
        first
            .observe(&rt, &run("first"), &report(0, &initial, false))
            .await;
        let mut broken = CommandEvidence::continuing(first.history());
        broken.edited();
        broken
            .observe(&rt, &run("failed"), &report(1, &discovery_failure(), false))
            .await;
        for partial in [initial.as_str(), BOTH_PASSED] {
            let mut next = CommandEvidence::continuing(broken.history());
            next.observe(&rt, &run("subset"), &report(0, partial, false))
                .await;
            assert!(next.has_prior_failure());
            let complete = BOTH_PASSED
                .replace(
                    "test_remove (",
                    "test_existing (test_items.Items.test_existing) ... ok\ntest_remove (",
                )
                .replace("Ran 2 tests", "Ran 3 tests");
            next.observe(&rt, &run("all"), &report(0, &complete, false))
                .await;
            assert!(!next.needs_review());
        }
    }

    #[tokio::test]
    async fn unittest_discovery_checks_previous_cases_after_edits_and_resume() {
        let rt = runtime();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let pass = report(0, BOTH_PASSED, false);
        let changed = BOTH_PASSED.replace("test_add", "test_additional");
        for cmd in [
            "python3 -B -m unittest -v",
            "python3 -m unittest discover -v",
            "python -m unittest discover -s tests --verbose",
        ] {
            let mut first = CommandEvidence::default();
            first.observe(&rt, &run("first", cmd), &pass).await;
            let next = CommandEvidence::continuing(first.history());
            for mut evidence in [first, next] {
                evidence.edited();
                evidence
                    .observe(&rt, &run("second", cmd), &report(0, &changed, false))
                    .await;
                assert!(evidence.needs_review(), "{cmd}");
                evidence.observe(&rt, &run("third", cmd), &pass).await;
                assert!(!evidence.needs_review(), "{cmd}");
            }
        }
    }

    #[tokio::test]
    async fn unittest_discovery_can_recover_the_same_suite_after_an_intervening_failure() {
        let rt = runtime();
        let run = |id| {
            call(
                id,
                EXEC_COMMAND_ID,
                json!({"cmd":"python3 -B -m unittest -v"}),
            )
        };
        let pass = report(0, BOTH_PASSED, false);
        let mut first = CommandEvidence::default();
        first.observe(&rt, &run("first"), &pass).await;
        let mut broken = CommandEvidence::continuing(first.history());
        broken.edited();
        broken
            .observe(&rt, &run("failed"), &report(1, ONE_FAILED, false))
            .await;
        let mut fixed = CommandEvidence::continuing(broken.history());
        fixed.edited();
        let sibling = BOTH_PASSED.replace("test_add", "test_additional");
        fixed
            .observe(&rt, &run("wrong"), &report(0, &sibling, false))
            .await;
        assert!(fixed.has_prior_failure());
        fixed.observe(&rt, &run("correct"), &pass).await;
        assert!(!fixed.needs_review());
    }

    #[tokio::test]
    async fn unittest_discovery_does_not_settle_a_focused_failure() {
        let rt = runtime();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let mut evidence = CommandEvidence::default();
        evidence
            .observe(&rt, &run("red", FOCUS), &report(1, ONE_FAILED, false))
            .await;
        let pass = report(0, BOTH_PASSED, false);
        evidence
            .observe(&rt, &run("broad", "python3 -B -m unittest -v"), &pass)
            .await;
        assert!(evidence.needs_review());
        evidence.observe(&rt, &run("module", SUITE), &pass).await;
        assert!(!evidence.needs_review());
    }

    #[tokio::test]
    async fn inherited_selection_survives_a_different_or_unrecognized_recheck() {
        let rt = runtime();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let prefix = format!("git diff --check && {SUITE}");
        let pass = report(0, BOTH_PASSED, false);
        let changed = BOTH_PASSED.replace("test_add", "test_additional");
        for original in [SUITE, &prefix] {
            let mut first = CommandEvidence::default();
            first.observe(&rt, &run("one", original), &pass).await;
            let retries = if original == SUITE {
                vec![SUITE, &prefix]
            } else {
                vec![original]
            };
            for retry in retries {
                for output in [&changed[..], "", "unrecognized"] {
                    let mut next = CommandEvidence::continuing(first.history());
                    next.edited();
                    next.observe(&rt, &run("two", retry), &report(0, output, false))
                        .await;
                    assert!(next.has_prior_stale(), "{original} / {retry} / {output}");
                    assert!(next.stale_reports().is_empty());
                    let mut later = CommandEvidence::continuing(next.history());
                    later
                        .observe(&rt, &run("three", original), &report(0, &changed, false))
                        .await;
                    assert!(later.has_prior_stale());
                    later.observe(&rt, &run("four", original), &pass).await;
                    assert!(!later.needs_review());
                }
            }
        }
    }

    #[tokio::test]
    async fn inherited_failure_requires_the_original_case_on_direct_retry() {
        let rt = runtime();
        let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":FOCUS}));
        let mut first = CommandEvidence::default();
        first
            .observe(&rt, &run("one"), &report(1, ONE_FAILED, false))
            .await;
        let mut next = CommandEvidence::continuing(first.history());
        let passed = BOTH_PASSED
            .replace("test_remove (test_items.Items.test_remove) ... ok\n", "")
            .replace("Ran 2 tests", "Ran 1 test");
        let sibling = passed.replace("test_add", "test_additional");
        next.observe(&rt, &run("two"), &report(0, &sibling, false))
            .await;
        assert!(next.has_prior_failure());
        next.observe(&rt, &run("three"), &report(0, &passed, false))
            .await;
        assert!(!next.needs_review());
    }

    #[tokio::test]
    async fn same_command_requires_the_observed_failing_case_on_retry() {
        let rt = runtime();
        let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":FOCUS}));
        let mut evidence = CommandEvidence::default();
        evidence
            .observe(&rt, &run("original"), &report(1, ONE_FAILED, false))
            .await;
        evidence.edited();
        let passed = BOTH_PASSED
            .replace("test_remove (test_items.Items.test_remove) ... ok\n", "")
            .replace("Ran 2 tests", "Ran 1 test");
        let sibling = passed.replace("test_add", "test_additional");
        evidence
            .observe(&rt, &run("sibling"), &report(0, &sibling, false))
            .await;
        assert!(evidence.needs_review());
        evidence
            .observe(&rt, &run("confirmed"), &report(0, &passed, false))
            .await;
        assert!(!evidence.needs_review());
    }

    #[tokio::test]
    async fn broader_named_recheck_settles_only_the_matching_local_failure() {
        let rt = runtime();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let fail = report(1, ONE_FAILED, false);
        let pass = report(0, BOTH_PASSED, false);
        let mut evidence = CommandEvidence::default();
        evidence.observe(&rt, &run("red", FOCUS), &fail).await;
        assert!(evidence.needs_review());
        let prior = evidence.history();
        evidence.edited();
        evidence.observe(&rt, &run("green", SUITE), &pass).await;
        assert!(!evidence.needs_review());
        assert!(evidence.history().failed.is_empty());
        assert_eq!(
            evidence.history().fresh,
            BTreeSet::from([list_identity(FOCUS), list_identity(SUITE)])
        );
        evidence.edited();
        assert!(evidence.needs_review());
        let issue = draft_review::step_limit_issue(&evidence);
        assert!(issue.starts_with("verification_failed:"));
        assert!(issue.contains("passed before the last edit"));
        assert!(issue.contains("No model steps remained"));
        evidence
            .observe(&rt, &run("failed-again", FOCUS), &fail)
            .await;
        let issue = draft_review::step_limit_issue(&evidence);
        assert!(issue.contains("exited unsuccessfully"));
        assert!(!issue.contains("passed before the last edit"));
        let mut resumed = CommandEvidence::continuing(prior);
        resumed.observe(&rt, &run("green", SUITE), &pass).await;
        assert!(resumed.has_prior_failure());
        assert!(resumed.needs_review());
    }

    #[tokio::test]
    async fn covered_case_is_required_again_after_an_edit_even_when_the_suite_exits_zero() {
        let rt = runtime();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let mut evidence = CommandEvidence::default();
        evidence
            .observe(&rt, &run("fail", FOCUS), &report(1, ONE_FAILED, false))
            .await;
        evidence.edited();
        evidence
            .observe(&rt, &run("full", SUITE), &report(0, BOTH_PASSED, false))
            .await;
        assert!(!evidence.needs_review());
        let mut next = CommandEvidence::continuing(evidence.history());
        // The test was renamed or removed since the first full run. The
        // invocation is identical and exits zero, but the case is absent.
        let changed = report(0, &BOTH_PASSED.replace("test_add", "test_replace"), false);
        for scope in [&mut evidence, &mut next] {
            scope.edited();
            scope.observe(&rt, &run("changed", SUITE), &changed).await;
            assert!(scope.needs_review());
        }
        assert_eq!(
            evidence.history().failed,
            BTreeSet::from([list_identity(FOCUS)])
        );
        assert_eq!(
            next.history().stale,
            BTreeSet::from([list_identity(FOCUS), list_identity(SUITE)])
        );
        // Only a local failure can be cleared by a different command.
        for scope in [&mut evidence, &mut next] {
            scope
                .observe(&rt, &run("restored", SUITE), &report(0, BOTH_PASSED, false))
                .await;
        }
        assert!(!evidence.needs_review());
        assert_eq!(next.history().stale, BTreeSet::from([list_identity(FOCUS)]));
    }

    #[tokio::test]
    async fn named_recheck_requires_complete_later_results_in_the_same_scope() {
        let rt = runtime();
        let run = |id, args| call(id, EXEC_COMMAND_ID, args);
        let fail = report(1, ONE_FAILED, false);
        let pass = report(0, BOTH_PASSED, false);
        for args in [
            json!({"cmd": SUITE, "workdir":"other"}),
            json!({"cmd": SUITE, "sandbox_permissions":"require_escalated"}),
            json!({"cmd": SUITE.replace("python3", "python")}),
            json!({"cmd": format!("{SUITE} && true")}),
            json!({"cmd": format!("echo ignored && {SUITE}")}),
            json!({"cmd": format!("NO_COLOR=1 {SUITE}")}),
        ] {
            let mut evidence = CommandEvidence::default();
            evidence
                .observe(&rt, &run("red", json!({"cmd": FOCUS})), &fail)
                .await;
            evidence.observe(&rt, &run("new", args), &pass).await;
            assert!(evidence.needs_review());
            assert_eq!(evidence.history().failed.len(), 1);
        }
        for partial in [
            report(0, BOTH_PASSED, true),
            report(0, &BOTH_PASSED.replace("test_add", "test_update"), false),
            report(0, &BOTH_PASSED.replace("Items.", "Other."), false),
            report(0, &BOTH_PASSED.replace(" ... ok", " ... skipped"), false),
        ] {
            let mut evidence = CommandEvidence::default();
            evidence
                .observe(&rt, &run("red", json!({"cmd": FOCUS})), &fail)
                .await;
            evidence
                .observe(&rt, &run("new", json!({"cmd": SUITE})), &partial)
                .await;
            assert_eq!(evidence.history().failed.len(), 1);
        }
        for start_first in [false, true] {
            let mut evidence = CommandEvidence::default();
            let launch = run("launch", json!({"cmd":SUITE}));
            let check = run("red", json!({"cmd":FOCUS}));
            if start_first {
                evidence
                    .observe(&rt, &launch, &result("", Some(1), false))
                    .await;
                evidence.observe(&rt, &check, &fail).await;
            } else {
                evidence.observe(&rt, &check, &fail).await;
                evidence
                    .observe(&rt, &launch, &result("", Some(1), false))
                    .await;
                evidence.edited();
            }
            let poll = call("late", WRITE_STDIN_ID, json!({"session_id":1}));
            evidence.observe(&rt, &poll, &pass).await;
            assert_eq!(evidence.history().failed.len(), 1);
        }
    }

    #[tokio::test]
    async fn failed_check_needs_a_complete_matching_retry_started_after_failure() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":"pytest -q"}));
        let poll = |id, session: u64| call(id, WRITE_STDIN_ID, json!({"session_id":session}));
        let pass = result("1 passed in 0.01s", None, false);
        let failed = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":1,"stdout":"1 failed","stderr":"","dropped_bytes":0,"truncated":false
            })),
        };
        for (name, id) in [("early", 1), ("later", 2)] {
            evidence
                .observe(&rt, &run(name), &result("", Some(id), false))
                .await;
        }
        evidence.observe(&rt, &poll("failed", 2), &failed).await;
        evidence.observe(&rt, &poll("old", 1), &pass).await;
        assert!(evidence.needs_review());
        assert_eq!(
            evidence.failed_reports(),
            &BTreeSet::from([ModelToolCallId::new("failed")])
        );
        assert!(draft_review::issue(&evidence).starts_with("verification_failed:"));
        assert!(evidence.issue().is_none());
        assert!(evidence.history().stale.is_empty());
        assert!(evidence.history().fresh.is_empty());

        for (id, args) in [
            ("other", json!({"cmd":"pytest -q -k other"})),
            ("dir", json!({"cmd":"pytest -q","workdir":"sub"})),
            (
                "escalated",
                json!({"cmd":"pytest -q","sandbox_permissions":"require_escalated"}),
            ),
        ] {
            evidence
                .observe(&rt, &call(id, EXEC_COMMAND_ID, args), &pass)
                .await;
            assert!(evidence.needs_review());
        }
        evidence
            .observe(&rt, &run("short"), &result("", None, true))
            .await;
        assert!(evidence.needs_review());
        evidence.observe(&rt, &run("retry"), &pass).await;
        assert!(!evidence.needs_review());
    }

    #[tokio::test]
    async fn failed_identities_survive_partial_retries_and_do_not_resurrect() {
        let rt = runtime();
        let mut first = CommandEvidence::default();
        let check = |id, name| call(id, EXEC_COMMAND_ID, json!({"cmd":name}));
        let run = |id| check(id, "cargo test primary");
        let other = |id| check(id, "cargo test secondary");
        let failed = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":101,"stdout":"","stderr":"error","dropped_bytes":0,"truncated":false
            })),
        };
        let pass = result("1 passed", None, false);
        first.observe(&rt, &run("a"), &failed).await;
        first.observe(&rt, &run("b"), &failed).await;
        first.observe(&rt, &other("c"), &failed).await;
        let keys = first.history().failed;
        assert_eq!(keys.len(), 2);

        let mut next = CommandEvidence::continuing(first.history());
        assert!(next.tests().is_empty() && next.failed_reports().is_empty());
        assert!(next.needs_review() && !next.unsettled());
        assert!(draft_review::issue(&next).starts_with("verification_failed:"));
        next.observe(
            &rt,
            &run("a"),
            &result(&format!("{START}{END}"), None, false),
        )
        .await;
        next.observe(&rt, &run("b"), &result("", None, true)).await;
        next.observe(&rt, &run("c"), &result("", Some(7), false))
            .await;
        next.observe(&rt, &call("write", FILE_WRITE_ID, json!({})), &pass)
            .await;
        next.observe(
            &rt,
            &call("done", WRITE_STDIN_ID, json!({"session_id":7})),
            &pass,
        )
        .await;
        assert_eq!(next.history().failed, keys);
        assert!(!next.history().stale.is_empty());

        let mut last = CommandEvidence::continuing(next.history());
        assert!(last.has_prior_failure() && last.has_prior_stale());
        last.observe(&rt, &run("a"), &pass).await;
        assert!(!last.has_prior_stale());
        assert_eq!(last.history().failed.len(), 1);
        assert!(last.needs_review());
        last.observe(&rt, &other("c"), &pass).await;
        assert!(!last.needs_review());
        assert!(!CommandEvidence::continuing(last.history()).needs_review());
    }

    #[tokio::test]
    async fn failed_chains_can_explain_partial_results_but_never_settle_tests() {
        let rt = runtime();
        let failed = |truncated| ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":7,"stdout":"2 passed","stderr":"later check failed",
                "dropped_bytes":0,"truncated":truncated
            })),
        };
        let chain = "pytest -q && sh -c 'exit 7'";
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let mut evidence = CommandEvidence::default();
        evidence
            .observe(&rt, &run("alone", chain), &failed(false))
            .await;
        assert!(evidence.needs_review() && evidence.supplemental.is_none());
        assert_eq!(evidence.tests()[0].command.cmd, chain);
        assert_eq!(evidence.tests()[0].exit, 7);

        // A compound script in the tail is outside the literal-list
        // grammar. It can only supplement an existing review.
        let chain = "pytest -q && sh -c 'echo checking; exit 7'";
        let mut evidence = CommandEvidence::default();
        evidence
            .observe(&rt, &run("alone", chain), &failed(false))
            .await;
        assert!(evidence.supplemental.is_none() && !evidence.needs_review());
        evidence
            .observe(&rt, &run("failure", "pytest -k selected"), &failed(false))
            .await;
        evidence.edited();
        for (i, args) in [
            json!({"cmd":"cat log && exit 7"}),
            json!({"cmd":"echo 'pytest && exit 7'"}),
            json!({"cmd":"pytest &&"}),
            json!({"cmd":chain,"workdir":"elsewhere"}),
            json!({"cmd":chain,"sandbox_permissions":"require_escalated"}),
        ]
        .into_iter()
        .enumerate()
        {
            evidence
                .observe(
                    &rt,
                    &call(&format!("other-{i}"), EXEC_COMMAND_ID, args),
                    &failed(false),
                )
                .await;
            assert!(evidence.supplemental.is_none());
        }
        evidence
            .observe(&rt, &run("partial", chain), &failed(true))
            .await;
        assert!(evidence.supplemental.is_none());
        evidence
            .observe(&rt, &run("chain", chain), &failed(false))
            .await;
        // A subsequent success for another suite must not erase the
        // nonzero exit and partial result from the first chain.
        evidence
            .observe(
                &rt,
                &run("other-suite", "pytest -k other && git diff --check"),
                &result("1 passed", None, false),
            )
            .await;
        let extra = evidence.supplemental.as_ref().unwrap();
        assert_eq!(extra.call.as_str(), "chain");
        assert_eq!(extra.command.cmd, chain);
        assert_eq!(extra.exit, 7);
        assert_eq!(evidence.tests().len(), 2);
        assert_eq!(evidence.tests()[1].kind, ReceiptKind::ObservedList);
        assert!(evidence.needs_review());
        assert_eq!(evidence.history().failed.len(), 1);
        assert_eq!(
            evidence.history().fresh,
            BTreeSet::from([list_identity("pytest -k other && git diff --check")])
        );
        assert!(CommandEvidence::continuing(evidence.history())
            .supplemental
            .is_none());
        evidence.edited();
        assert!(evidence.supplemental.is_none());
    }

    #[tokio::test]
    async fn context_retry_preserves_unresolved_checks_across_runners() {
        let rt = runtime();
        for (suite, prefix, output) in [
            (
                "python3 -m unittest discover",
                "git status --porcelain",
                "Ran 2 tests in 0.01s\n\nOK\n",
            ),
            (
                "cargo test --workspace",
                "git diff --check && git status --short",
                "running 1 test\ntest name ... ok\n",
            ),
            (
                "node --test",
                "git status -s && cargo fmt -- --check",
                "# tests 1\n# pass 1\n",
            ),
        ] {
            let mut evidence = CommandEvidence::default();
            let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
            let pass = result(output, None, false);
            evidence.observe(&rt, &run("initial", suite), &pass).await;
            evidence.edited();
            let before = evidence.history();
            assert_eq!(before.stale.len(), 1);
            let chain = format!("{prefix} && {suite}");
            assert!(DirectTest::after_checks(&chain).is_none());
            assert_eq!(DirectTest::report_command(&chain), chain);
            evidence.observe(&rt, &run("recent", &chain), &pass).await;
            let extra = evidence.supplemental.as_ref().expect("current observation");
            assert_eq!(extra.call.as_str(), "recent");
            assert_eq!(extra.command.cmd, chain);
            assert_eq!(evidence.tests().len(), 1);
            assert_eq!(evidence.history().stale, before.stale);
            assert!(evidence.history().fresh.is_empty() && evidence.needs_review());
            evidence.edited();
            assert!(evidence.supplemental.is_none());
        }
    }

    #[tokio::test]
    async fn context_retry_requires_one_complete_current_execution_in_the_original_scope() {
        let rt = runtime();
        let suite = "python3 -m unittest tests";
        let chain = "git status --short && python3 -m unittest tests";
        let run = |id, args| call(id, EXEC_COMMAND_ID, args);
        let pass = result("Ran 1 test in 0.01s\n\nOK\n", None, false);
        let mut evidence = CommandEvidence::default();
        evidence
            .observe(
                &rt,
                &run("initial", json!({"cmd":suite})),
                &report(1, "FAILED", false),
            )
            .await;
        for (index, cmd) in [
            "cat saved && python3 -m unittest tests",
            "git status --short && echo ok && python3 -m unittest tests",
            "git show && python3 -m unittest tests",
            "git status -s --ignored && python3 -m unittest tests",
            "git status -s || python3 -m unittest tests",
            "git status -s && python3 -m unittest other",
            "git status -s && python3 -m unittest tests && true",
            "git status -s && python3 -m unittest tests | cat",
        ]
        .iter()
        .enumerate()
        {
            evidence
                .observe(
                    &rt,
                    &call(
                        &format!("other-{index}"),
                        EXEC_COMMAND_ID,
                        json!({"cmd":cmd}),
                    ),
                    &pass,
                )
                .await;
            assert!(evidence.supplemental.is_none(), "{cmd}");
        }
        for (id, args, outcome) in [
            (
                "scope",
                json!({"cmd":chain,"workdir":"other"}),
                pass.clone(),
            ),
            (
                "grant",
                json!({"cmd":chain,"sandbox_permissions":"require_escalated"}),
                pass.clone(),
            ),
            (
                "short-circuit",
                json!({"cmd":chain}),
                report(1, "aborted", false),
            ),
            ("cut", json!({"cmd":chain}), result("ok", None, true)),
            ("old", json!({"cmd":chain}), result("", Some(5), false)),
        ] {
            evidence.observe(&rt, &run(id, args), &outcome).await;
            assert!(evidence.supplemental.is_none(), "{id}");
        }
        evidence.edited();
        let poll = call("end", WRITE_STDIN_ID, json!({"session_id":5,"chars":""}));
        evidence.observe(&rt, &poll, &pass).await;
        assert!(evidence.supplemental.is_none());
        evidence
            .observe(&rt, &run("clean", json!({"cmd":chain})), &pass)
            .await;
        assert!(evidence.supplemental.is_some());
        assert_eq!(evidence.failed_reports().len(), 1);
        assert!(evidence.needs_review());
    }

    #[tokio::test]
    async fn late_success_cannot_supply_context_for_a_failure_observed_after_launch() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let suite = "python3 -m unittest tests";
        let earlier = call(
            "earlier",
            EXEC_COMMAND_ID,
            json!({"cmd":format!("git status -s && {suite}")}),
        );
        let later = call("later", EXEC_COMMAND_ID, json!({"cmd":suite}));
        let poll = call("end", WRITE_STDIN_ID, json!({"session_id":9,"chars":""}));
        evidence
            .observe(&rt, &earlier, &result("", Some(9), false))
            .await;
        evidence
            .observe(&rt, &later, &report(1, "FAILED", false))
            .await;
        evidence
            .observe(&rt, &poll, &result("OK", None, false))
            .await;
        assert_eq!(evidence.failed_reports().len(), 1);
        assert!(evidence.supplemental.is_none());
    }

    #[tokio::test]
    async fn formatting_then_retrying_the_exact_failed_test_only_adds_review_context() {
        let rt = runtime();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let mut evidence = CommandEvidence::default();
        let failure = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":101,"stdout":"","stderr":"compilation failed",
                "dropped_bytes":0,"truncated":false
            })),
        };
        let success = result("test result: ok. 2 passed; 0 failed", None, false);
        let suite = "cargo test --test routes";
        let retry = "cargo fmt --all && cargo test --test routes";
        evidence.observe(&rt, &run("red", suite), &failure).await;
        evidence.edited();
        let unresolved = evidence.history().failed;
        assert_eq!(unresolved.len(), 1);
        for (index, cmd) in [
            "cargo fmt --all && cargo test --test other",
            "cargo fmt --all && cargo test --test routes --no-run",
            "cargo fmt --all && echo ok && cargo test --test routes",
            "cargo fmt --all && cargo test --test routes || true",
            "cargo fmt --all && cargo test --test routes && cat saved",
            "cargo fmt -- --emit stdout && cargo test --test routes",
        ]
        .iter()
        .enumerate()
        {
            evidence
                .observe(
                    &rt,
                    &call(
                        &format!("unrelated-{index}"),
                        EXEC_COMMAND_ID,
                        json!({"cmd":cmd}),
                    ),
                    &success,
                )
                .await;
            assert!(evidence.supplemental.is_none(), "{cmd}");
        }
        for (id, args) in [
            ("other-dir", json!({"cmd":retry,"workdir":"elsewhere"})),
            (
                "other-grant",
                json!({"cmd":retry,"sandbox_permissions":"require_escalated"}),
            ),
        ] {
            evidence
                .observe(&rt, &call(id, EXEC_COMMAND_ID, args), &success)
                .await;
            assert!(evidence.supplemental.is_none(), "{id}");
        }
        evidence
            .observe(&rt, &run("short-circuit", retry), &failure)
            .await;
        assert!(evidence.supplemental.is_none());
        for (id, cmd) in [
            ("all", retry),
            ("local", "cargo fmt && cargo test --test routes"),
        ] {
            evidence.observe(&rt, &run(id, cmd), &success).await;
            let extra = evidence.supplemental.as_ref().expect("visible retry");
            assert_eq!(extra.command.cmd, cmd);
            assert_eq!(extra.call.as_str(), id);
            assert_eq!(evidence.tests().len(), 1);
            assert_eq!(evidence.history().failed, unresolved);
            assert!(evidence.history().fresh.is_empty());
            assert!(evidence.needs_review());
        }
        evidence.edited();
        assert!(evidence.supplemental.is_none());
    }

    #[tokio::test]
    async fn matching_retry_after_format_can_explain_a_prior_turn_when_the_launch_was_silent() {
        let rt = runtime();
        let suite = "cargo test -p library";
        let chain = "cargo fmt --all && cargo test -p library";
        let success = result("test result: ok. 3 passed; 0 failed", None, false);
        let initial = call("prior", EXEC_COMMAND_ID, json!({"cmd":suite}));
        let mut first = CommandEvidence::default();
        first.observe(&rt, &initial, &success).await;
        let poll = call("end", WRITE_STDIN_ID, json!({"session_id":7,"chars":""}));
        for (variant, cmd, expected) in [
            ("inline", chain, true),
            ("silent", chain, true),
            ("stdout", chain, false),
            ("stderr", chain, false),
            ("cut", chain, false),
            ("intermediate", chain, false),
            ("edit", chain, false),
            ("different", "cargo fmt --all && cargo test -p other", false),
            ("directory", chain, false),
            ("grant", chain, false),
        ] {
            let mut current = CommandEvidence::continuing(first.history());
            current.edited();
            let mut args = json!({"cmd":cmd});
            if variant == "directory" {
                args["workdir"] = json!("sub");
            }
            if variant == "grant" {
                args["sandbox_permissions"] = json!("require_escalated");
            }
            let start = call("launch", EXEC_COMMAND_ID, args);
            let inline = variant == "inline";
            if inline {
                current.observe(&rt, &start, &success).await;
            } else {
                let launch = ToolOutcome::Completed {
                    output: ToolOutput::inline(json!({
                        "alive":true,"exit_code":null,"session_id":7,
                        "stdout": if variant=="stdout" {"start"} else {""},
                        "stderr": if variant=="stderr" {"warn"} else {""},
                        "truncated":variant=="cut","dropped_bytes":0
                    })),
                };
                current.observe(&rt, &start, &launch).await;
                if variant == "edit" {
                    current.edited();
                }
                if variant == "intermediate" {
                    let step = call("more", WRITE_STDIN_ID, json!({"session_id":7,"chars":""}));
                    current
                        .observe(&rt, &step, &result("partial", Some(7), false))
                        .await;
                }
                current.observe(&rt, &poll, &success).await;
            }
            assert!(current.has_prior_stale() && current.needs_review());
            assert!(current.tests().is_empty() && !current.unsettled());
            assert_eq!(current.supplemental.is_some(), expected, "{variant}");
            if let Some(extra) = &current.supplemental {
                assert_eq!(extra.command.cmd, chain);
                assert_eq!(extra.call.as_str(), if inline { "launch" } else { "end" });
                current.edited();
                assert!(current.supplemental.is_none());
            }
        }
    }

    #[tokio::test]
    async fn check_prefixes_review_empty_and_ambiguous_reports_including_polls() {
        let rt = runtime();
        let empty = "running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n";
        for (cmd, output, ambiguous) in [
            ("cargo fmt --all -- --check && cargo test absent", empty.to_owned(), false),
            ("git diff --check && python3 -m unittest", "s\n----------------------------------------------------------------------\nRan 1 test in 0.001s\n\nOK (skipped=1)\n".to_owned(), false),
            ("git diff --check && cargo test missing && echo done", format!("{empty}done\n"), true),
            ("git diff --check && npm test --if-present", "ready\n".to_owned(), true),
        ] {
            let mut evidence = CommandEvidence::default();
            let run = call("start", EXEC_COMMAND_ID, json!({"cmd":cmd}));
            evidence.observe(&rt, &run, &result(&output[..3], Some(14), false)).await;
            assert!(evidence.unsettled() && !evidence.needs_review());
            let poll = call("end", WRITE_STDIN_ID, json!({"session_id":14,"chars":""}));
            evidence.observe(&rt, &poll, &result(&output[3..], None, false)).await;
            assert!(evidence.needs_review() && !evidence.unsettled(), "{cmd}");
            let [receipt] = evidence.tests() else { panic!("expected one list for {cmd}") };
            assert_eq!(receipt.command.cmd, cmd);
            assert_eq!(receipt.call.as_str(), "end");
            assert_eq!(evidence.empty_reports().contains(&receipt.call), !ambiguous);
            assert_eq!(evidence.ambiguous_reports().contains(&receipt.call), ambiguous);
            assert!(evidence.history().fresh.is_empty());
        }
    }

    #[tokio::test]
    async fn skipped_quiet_retry_after_checks_keeps_the_failed_list_across_runs() {
        let rt = runtime();
        let command = "git diff --check && pytest -qq";
        let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":command}));
        let failed = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":1,"stdout":"F [100%]\n","stderr":"",
                "dropped_bytes":0,"truncated":false
            })),
        };
        let mut evidence = CommandEvidence::default();
        evidence.observe(&rt, &run("failed"), &failed).await;
        let history = evidence.history();
        assert_eq!(history.failed.len(), 1);
        let mut next = CommandEvidence::continuing(history.clone());
        next.observe(&rt, &run("skipped"), &result("s [100%]\n", None, false))
            .await;
        assert!(next.needs_review() && next.has_prior_failure());
        assert_eq!(next.empty_reports().len(), 1);
        assert_eq!(next.history().failed, history.failed);
        assert!(next.history().fresh.is_empty());
        let mut last = CommandEvidence::continuing(next.history());
        last.observe(&rt, &run("passed"), &result(". [100%]\n", None, false))
            .await;
        assert!(!last.needs_review());
    }

    #[tokio::test]
    async fn check_prefix_failure_belongs_to_the_list_even_when_tests_never_started() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let chain = "git diff --check && cargo fmt --check && cargo test";
        let failed = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":2,"stdout":"trailing whitespace","stderr":"",
                "dropped_bytes":0,"truncated":false
            })),
        };
        let pass = result("test result: ok. 1 passed; 0 failed", None, false);
        for (i, cmd) in [
            "cat report && cargo test",
            "echo 'git diff --check && cargo test'",
            "git diff --check && cargo test || true",
            "git diff --check && cargo test --no-run",
            "git diff --check && cargo test | cat",
            "cargo fmt --all && cargo test",
        ]
        .into_iter()
        .enumerate()
        {
            evidence
                .observe(
                    &rt,
                    &call(&format!("other-{i}"), EXEC_COMMAND_ID, json!({"cmd":cmd})),
                    &failed,
                )
                .await;
        }
        assert!(evidence.tests().is_empty() && !evidence.needs_review());
        evidence.observe(&rt, &run("red", chain), &failed).await;
        assert!(evidence.needs_review());
        let [receipt] = evidence.tests() else {
            panic!("expected failure of whole command")
        };
        assert_eq!(receipt.kind, ReceiptKind::List);
        assert_eq!(receipt.exit, 2);
        assert_eq!(receipt.command.cmd, chain);
        let mut next = CommandEvidence::continuing(evidence.history());
        next.observe(&rt, &run("part", "cargo test"), &pass).await;
        assert!(next.has_prior_failure() && next.needs_review());
        next.observe(&rt, &run("exact", chain), &pass).await;
        assert!(!next.needs_review());
    }

    #[tokio::test]
    async fn checks_before_a_test_supply_context_without_settling_stale_or_failed_checks() {
        let rt = runtime();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let suite = "cargo test -p parser";
        let chain = "cargo fmt --all -- --check && cargo test -p parser && cargo test -p tools && git diff --check";
        let pass = result("test result: ok. 3 passed; 0 failed", None, false);
        let failed = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":1,"stdout":"1 failed","stderr":"",
                "dropped_bytes":0,"truncated":false
            })),
        };
        let mut evidence = CommandEvidence::default();
        evidence.observe(&rt, &run("alone", chain), &pass).await;
        assert!(evidence.supplemental.is_none() && !evidence.needs_review());
        assert_eq!(evidence.history().fresh.len(), 1);
        // Start separately so the list below is a sibling, not an
        // exact rerun of a check invalidated by the edit.
        let mut evidence = CommandEvidence::default();
        evidence
            .observe(&rt, &run("red", "cargo test --workspace"), &failed)
            .await;
        evidence.observe(&rt, &run("prior", suite), &pass).await;
        evidence.edited();
        for (i, cmd) in [
            "cat results && cargo test",
            "printf ok && cargo test",
            "cargo fmt --all && cargo test",
            "cargo fmt -- --check && echo 'cargo test'",
            "git diff --check && cargo test --no-run",
            "git diff --check && cargo test || true",
            "git diff --check && cargo test &&",
            "git diff --check && cargo test && cat $(pwd)",
        ]
        .iter()
        .enumerate()
        {
            evidence
                .observe(
                    &rt,
                    &call(&format!("other-{i}"), EXEC_COMMAND_ID, json!({"cmd":cmd})),
                    &pass,
                )
                .await;
            assert!(evidence.supplemental.is_none(), "{cmd}");
        }
        // A failed list and its exact retry are primary evidence. Keep
        // them separate from a successful sibling added as context only.
        let mut retry = CommandEvidence::continuing(evidence.history());
        retry
            .observe(&rt, &run("failed-check", chain), &failed)
            .await;
        assert!(retry.supplemental.is_none());
        assert_eq!(retry.history().failed.len(), 2);
        retry
            .observe(&rt, &run("partial", chain), &result("3 passed", None, true))
            .await;
        assert_eq!(retry.history().failed.len(), 2);
        retry.observe(&rt, &run("fresh", chain), &pass).await;
        assert_eq!(retry.history().failed, evidence.history().failed);
        assert_eq!(retry.history().stale, evidence.history().stale);
        assert!(retry.needs_review() && retry.supplemental.is_none());
        evidence
            .observe(&rt, &run("partial", chain), &result("3 passed", None, true))
            .await;
        assert!(evidence.supplemental.is_none());
        for (id, cmd) in [("fresh", chain), ("other", "git diff --check && pytest -q")] {
            evidence.observe(&rt, &run(id, cmd), &pass).await;
            let extra = evidence.supplemental.as_ref().expect("fresh test output");
            assert_eq!(extra.call.as_str(), id);
            assert_eq!(extra.command.cmd, cmd);
            assert_eq!(
                evidence.tests().last().unwrap().kind,
                ReceiptKind::ObservedList
            );
            assert_eq!(evidence.stale_reports().len(), 1);
            assert_eq!(evidence.failed_reports().len(), 1);
            assert!(evidence.needs_review());
            assert!(evidence.history().fresh.contains(&list_identity(cmd)));
            assert!(!evidence.history().fresh.contains(&list_identity(suite)));
        }
        evidence.edited();
        assert!(evidence.supplemental.is_none());
    }

    #[tokio::test]
    async fn successful_suite_chain_can_explain_a_pass_after_an_empty_filter() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let suite = "cargo test -p lib && python3 -c 'print(2 + 3)'";
        let pass = result("running 2 tests\ntest one ... ok\ntest two ... ok\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n",None,false);
        evidence.observe(&rt, &run("alone", suite), &pass).await;
        assert!(evidence.supplemental.is_none() && !evidence.needs_review());
        assert_eq!(evidence.history().fresh.len(), 1);
        // Start separately so the list below is a sibling, not an
        // exact rerun of a check invalidated by the edit.
        let mut evidence = CommandEvidence::default();
        let empty = result("running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 2 filtered out; finished in 0.01s\n", None, false);
        evidence
            .observe(&rt, &run("empty", "cargo test -p lib absent"), &empty)
            .await;
        assert!(evidence.needs_review());
        evidence.edited();
        for (i, args) in [
            json!({"cmd":"echo ok && cargo test"}),
            json!({"cmd":"cargo test && cargo fmt; true"}),
            json!({"cmd":"cargo test --no-run && git status"}),
            json!({"cmd":"cargo test &&"}),
            json!({"cmd":"cargo test && (git status)"}),
            json!({"cmd":"cargo test && echo $(git status)"}),
            json!({"cmd":"cargo test && echo 'unfinished"}),
            json!({"cmd":suite,"workdir":"elsewhere"}),
            json!({"cmd":suite,"sandbox_permissions":"require_escalated"}),
        ]
        .into_iter()
        .enumerate()
        {
            evidence
                .observe(
                    &rt,
                    &call(&format!("other-{i}"), EXEC_COMMAND_ID, args),
                    &pass,
                )
                .await;
            assert!(evidence.supplemental.is_none());
        }
        evidence
            .observe(&rt, &run("cut", suite), &result("passed", None, true))
            .await;
        evidence.observe(&rt, &run("zero", suite), &empty).await;
        assert!(evidence.supplemental.is_none());
        evidence.observe(&rt, &run("suite", suite), &pass).await;
        let extra = evidence.supplemental.as_ref().unwrap();
        assert_eq!(extra.command.cmd, suite);
        assert_eq!(extra.exit, 0);
        assert_eq!(
            evidence
                .tests()
                .iter()
                .filter(|r| r.kind != ReceiptKind::ObservedList)
                .count(),
            2
        );
        assert_eq!(evidence.empty_reports().len(), 2);
        assert!(evidence
            .empty_reports()
            .contains(&ModelToolCallId::new("zero")));
        assert!(evidence.needs_review());
        assert!(evidence.history().fresh.contains(&list_identity(suite)));
        assert_eq!(
            evidence.history().incomplete,
            BTreeSet::from([list_identity("cargo test -p lib absent")])
        );
        assert!(!evidence
            .history()
            .fresh
            .contains(&list_identity("cargo test -p lib")));
        assert!(CommandEvidence::continuing(evidence.history())
            .supplemental
            .is_none());
        evidence.edited();
        assert!(evidence.supplemental.is_none());
    }

    #[tokio::test]
    async fn combined_retry_supplies_context_but_never_resolves_a_failed_test() {
        let rt = runtime();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let mut evidence = CommandEvidence::default();
        let failed = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":1,"stdout":"","stderr":"failed","dropped_bytes":0,"truncated":false
            })),
        };
        let cmd = "cargo test --lib";
        evidence.observe(&rt, &run("before", cmd), &failed).await;
        let combined = "cargo test --lib && git diff --check";
        let pass=result("running 1 test\ntest sample ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n",None,false);
        evidence.observe(&rt, &run("after", combined), &pass).await;
        assert_eq!(evidence.tests().len(), 2);
        assert_eq!(evidence.tests()[1].command.cmd, combined);
        assert!(evidence.needs_review());
        assert_eq!(evidence.history().failed.len(), 1);
        assert!(evidence.history().fresh.is_empty());
        let mut resumed = CommandEvidence::continuing(evidence.history());
        resumed.observe(&rt, &run("rerun", combined), &pass).await;
        assert_eq!(resumed.tests().len(), 1);
        assert!(resumed.has_prior_failure());
        resumed.observe(&rt, &run("direct", cmd), &pass).await;
        assert!(!resumed.needs_review());
        assert_eq!(resumed.history().fresh.len(), 1);
    }

    #[tokio::test]
    async fn combined_retry_cannot_supersede_a_failure_observed_after_launch() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let check = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":"pytest -q"}));
        let failure = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":1,"stdout":"","stderr":"failed","dropped_bytes":0,"truncated":false
            })),
        };
        evidence.observe(&rt, &check("first"), &failure).await;
        let background = call(
            "combined",
            EXEC_COMMAND_ID,
            json!({"cmd":"pytest -q && git diff --check"}),
        );
        evidence
            .observe(&rt, &background, &result("", Some(21), false))
            .await;
        evidence.observe(&rt, &check("later"), &failure).await;
        let poll = call("last", WRITE_STDIN_ID, json!({"session_id":21,"chars":""}));
        evidence
            .observe(&rt, &poll, &result("1 passed", None, false))
            .await;
        assert_eq!(evidence.tests().len(), 3);
        assert_eq!(evidence.tests()[2].kind, ReceiptKind::ObservedList);
        assert_eq!(evidence.failed_reports().len(), 2);
    }

    #[tokio::test]
    async fn combined_retry_requires_the_same_scope_and_a_complete_conjunction() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let initial = call("start", EXEC_COMMAND_ID, json!({"cmd":"pytest -q"}));
        evidence
            .observe(&rt, &initial, &result("passed", None, false))
            .await;
        evidence.edited();
        let cmd = "pytest -q && git status";
        for (i, args) in [
            json!({"cmd":"pytest -q || git status"}),
            json!({"cmd":"pytest -q && git status; true"}),
            json!({"cmd":"pytest -q && git status || true"}),
            json!({"cmd":"pytest -q && git status | cat"}),
            json!({"cmd":"pytest -q &&"}),
            json!({"cmd":"pytest -q other && git status"}),
            json!({"cmd":"pytest -q && 'unfinished"}),
            json!({"cmd":cmd,"workdir":"other"}),
            json!({"cmd":cmd,"sandbox_permissions":"require_escalated"}),
            json!({"cmd":cmd,"session":{"kind":"tty"}}),
        ]
        .into_iter()
        .enumerate()
        {
            evidence
                .observe(
                    &rt,
                    &call(&format!("other-{i}"), EXEC_COMMAND_ID, args),
                    &result("passed", None, false),
                )
                .await;
        }
        evidence
            .observe(
                &rt,
                &call("truncated", EXEC_COMMAND_ID, json!({"cmd":cmd})),
                &result("passed", None, true),
            )
            .await;
        // A different suite, directory or grant has its own edit marker,
        // but supplies no retry context for this test.
        assert_eq!(evidence.tests().len(), 4);
        assert!(evidence.tests()[1..]
            .iter()
            .all(|t| t.kind == ReceiptKind::ObservedList));
        assert_eq!(evidence.history().fresh.len(), 3);
        assert!(evidence
            .supplemental
            .as_ref()
            .is_none_or(|extra| extra.command.cmd != cmd));
        evidence
            .observe(
                &rt,
                &call("valid", EXEC_COMMAND_ID, json!({"cmd":cmd})),
                &result("passed", None, false),
            )
            .await;
        assert_eq!(evidence.tests().len(), 5);
        assert_eq!(evidence.tests()[4].kind, ReceiptKind::RetryContext);
        assert!(evidence.needs_review());
        evidence.edited();
        assert!(evidence.tests()[4].stale);
        assert_eq!(evidence.history().stale.len(), 4);
        assert!(!evidence.history().stale.contains(&list_identity(cmd)));
    }

    #[tokio::test]
    async fn first_test_list_reviews_negative_results_without_crediting_a_standalone_check() {
        let rt = runtime();
        let empty = "running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n";
        let pass = "running 1 test\ntest selected ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n";
        let cmd = "cargo test selected && git diff --check";
        for (text, review) in [
            (empty.to_owned(), true),
            (format!("{empty}checked\n"), true),
            (format!("{empty}{empty}checked\n"), true),
            (format!("{empty}{pass}"), false),
            (format!("{pass}{empty}"), false),
            (pass.to_owned(), false),
        ] {
            let mut evidence = CommandEvidence::default();
            let run = call("first", EXEC_COMMAND_ID, json!({"cmd":cmd}));
            evidence
                .observe(&rt, &run, &result(&text, None, false))
                .await;
            assert_eq!(evidence.needs_review(), review, "{text}");
            let expected = if review {
                BTreeSet::new()
            } else {
                BTreeSet::from([list_identity(cmd)])
            };
            assert_eq!(evidence.history().fresh, expected);
            if review {
                assert_eq!(evidence.tests().len(), 1);
                assert_eq!(evidence.tests()[0].command.cmd, cmd);
                if text.ends_with("checked\n") {
                    assert!(evidence.empty_reports().is_empty());
                    assert_eq!(evidence.tests()[0].kind, ReceiptKind::AmbiguousList);
                } else {
                    assert!(evidence.empty_reports().contains(&evidence.tests()[0].call));
                }
            }
        }
        for args in [
            json!({"cmd":"cat report && git diff --check"}),
            json!({"cmd":"cargo test --no-run && git status"}),
            json!({"cmd":"cargo test | cat && git status"}),
            json!({"cmd":"cargo test || true"}),
            json!({"cmd":cmd,"session":{"kind":"tty"}}),
            json!({"cmd":cmd,"session":{"kind":"pipe"}}),
        ] {
            let mut evidence = CommandEvidence::default();
            let run = call("other", EXEC_COMMAND_ID, args);
            evidence
                .observe(&rt, &run, &result(empty, None, false))
                .await;
            assert!(!evidence.needs_review());
        }
        let mut evidence = CommandEvidence::default();
        let run = call("split", EXEC_COMMAND_ID, json!({"cmd":cmd}));
        evidence
            .observe(&rt, &run, &result(&empty[..12], Some(21), false))
            .await;
        let poll = call("poll", WRITE_STDIN_ID, json!({"session_id":21,"chars":""}));
        evidence
            .observe(&rt, &poll, &result(&empty[12..], None, false))
            .await;
        assert!(evidence.needs_review());
        assert_eq!(evidence.tests()[0].command.cmd, cmd);
        assert!(!evidence.unsettled());
    }

    #[tokio::test]
    async fn mixed_runners_and_optional_scripts_cannot_settle_failed_lists() {
        let rt = runtime();
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let zero = "----------------------------------------------------------------------\nRan 0 tests in 0.000s\n\nOK\n";
        for (cmd, stdout, stderr) in [
            (
                "python3 -m unittest && ./suite --exact selected",
                "running 1 test\ntest selected ... ok\ntest result: ok. 1 passed\n",
                zero,
            ),
            ("npm test --if-present && echo ready", "ready\n", ""),
        ] {
            let mut evidence = CommandEvidence::default();
            let output = |code| ToolOutcome::Completed {
                output: ToolOutput::inline(json!({"alive":false,"exit_code":code,
                    "stdout":stdout,"stderr":stderr,"dropped_bytes":0,"truncated":false})),
            };
            evidence.observe(&rt, &run("failed", cmd), &output(1)).await;
            evidence.observe(&rt, &run("rerun", cmd), &output(0)).await;
            assert_eq!(evidence.tests()[1].kind, ReceiptKind::AmbiguousList);
            assert!(evidence.empty_reports().is_empty());
            assert_eq!(evidence.history().failed.len(), 1);
            assert!(evidence.history().fresh.is_empty());
        }
    }

    #[tokio::test]
    async fn a_failed_test_list_tracks_the_whole_command_only() {
        let rt = runtime();
        let cmd = "python3 -m unittest && git diff --check";
        let run = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let failed = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":1,"stdout":"","stderr":"FAILED (failures=1)",
                "dropped_bytes":0,"truncated":false
            })),
        };
        let mut evidence = CommandEvidence::default();
        evidence.observe(&rt, &run("first", cmd), &failed).await;
        assert!(evidence.needs_review());
        assert_eq!(evidence.tests()[0].command.cmd, cmd);
        assert_eq!(evidence.tests()[0].exit, 1);
        let prior = evidence.history();
        assert_eq!(prior.failed.len(), 1);
        assert!(!prior.failed.contains(
            &evidence.tests()[0]
                .command
                .identity_for("python3 -m unittest")
        ));
        let mut next = CommandEvidence::continuing(prior);
        let pass = result("Ran 1 test in 0.000s\n\nOK\n", None, false);
        next.observe(&rt, &run("single", "python3 -m unittest"), &pass)
            .await;
        assert!(next.has_prior_failure());
        next.observe(&rt, &run("whole", cmd), &pass).await;
        assert!(!next.needs_review());
    }

    #[tokio::test]
    async fn ordinary_nonzero_commands_do_not_trigger_test_review() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let failed = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":1,"stdout":"","stderr":"","dropped_bytes":0,"truncated":false
            })),
        };
        for cmd in ["rg miss", "python3 build.py", "cargo test --no-run"] {
            evidence
                .observe(
                    &rt,
                    &call(cmd, EXEC_COMMAND_ID, json!({"cmd":cmd})),
                    &failed,
                )
                .await;
        }
        assert!(evidence.tests().is_empty());
        assert!(!evidence.needs_review());
    }

    #[tokio::test]
    async fn ordinary_script_execution_does_not_require_test_review_after_writes() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let output = result("created output", None, false);
        evidence
            .observe(
                &rt,
                &call("cmd", EXEC_COMMAND_ID, json!({"cmd":"python3 example.py"})),
                &output,
            )
            .await;
        evidence
            .observe(&rt, &call("edit", FILE_WRITE_ID, json!({})), &output)
            .await;
        assert!(!evidence.needs_review());
    }

    #[test]
    fn direct_test_commands_exclude_readers_and_compound_shells() {
        for cmd in [
            "./suite --exact selected",
            "'/some dir/runner' selected --exact",
            "cargo test -p lib",
            "cargo +stable test",
            ".venv/bin/pytest -q",
            "PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 python3 -B -m pytest -qq",
            "python -m unittest discover",
            "python3.12 -B 'a file'",
            "node --test spec.js",
        ] {
            assert!(DirectTest::classify(cmd, true).is_some(), "{cmd}");
        }
        for cmd in [
            "cat tests.log",
            "rg pytest output",
            "printf 'cargo test'",
            "cargo test && cat log",
            "cargo test; true",
            "pytest | tee report",
            "sh -c 'cargo test'",
            "python3 -c 'print(1)'",
            "python -m unrelated",
            "node script.js --test",
            "pytest --collect-only",
            "cargo test --no-run",
            "./suite --list --exact name",
            "./suite",
            "pytest 'unterminated",
        ] {
            assert!(DirectTest::classify(cmd, true).is_none(), "{cmd}");
        }
    }

    #[test]
    fn package_test_commands_are_distinct_from_installation_listing_and_other_scripts() {
        assert_eq!(
            DirectTest::classify("npm run test -- --if-present", false),
            Some(DirectTest::Npm)
        );
        assert_eq!(
            DirectTest::classify("npm --silent run-script --if-present test", false),
            Some(DirectTest::OptionalNpm)
        );
        for cmd in [
            "npm test",
            "npm t -- --runInBand",
            "npm test --if-present",
            "npm run test -- --watch=false",
            "/opt/bin/npm --silent run-script test",
            "pnpm test",
            "pnpm run test --reporter dot",
            "yarn test",
            "yarn run test",
            "bun test",
            "bun run test",
        ] {
            assert!(DirectTest::classify(cmd, false).is_some(), "{cmd}");
        }
        for cmd in [
            "npm install test",
            "npm run",
            "npm run test:setup",
            "npm start test",
            "npm test --dry-run",
            "npm test -- --listTests",
            "npm run test -- --help",
            "npm test && echo ok",
            "npm test | cat",
            "npm exec test",
            "pnpm dlx test",
            "yarn add test",
            "bun run test.js",
        ] {
            assert!(DirectTest::classify(cmd, true).is_none(), "{cmd}");
        }
    }

    #[tokio::test]
    async fn optional_test_cannot_erase_a_failure_when_no_script_runs() {
        let rt = runtime();
        let failed = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":1,"stdout":"","stderr":"failed",
                "dropped_bytes":0,"truncated":false
            })),
        };
        for cmd in [
            "npm run test --if-present",
            "npm --if-present test",
            "npm run --if-present test",
        ] {
            let run = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
            let mut first = CommandEvidence::default();
            first.observe(&rt, &run("fail"), &failed).await;
            assert!(first.needs_review(), "{cmd}");
            assert_eq!(first.history().failed.len(), 1);

            let mut retry = CommandEvidence::continuing(first.history());
            retry
                .observe(&rt, &run("absent"), &result("", None, false))
                .await;
            assert!(retry.has_prior_failure() && retry.needs_review(), "{cmd}");
            assert!(retry.history().fresh.is_empty());
            assert_eq!(retry.empty_reports().len(), 1);

            let mut fixed = CommandEvidence::continuing(retry.history());
            fixed
                .observe(
                    &rt,
                    &run("fixed"),
                    &result("\n> test\n> node --test\n\npassed\n", None, false),
                )
                .await;
            assert!(!fixed.needs_review(), "{cmd}");
            assert_eq!(fixed.history().fresh.len(), 1);
        }
    }

    #[tokio::test]
    async fn skipped_package_retry_never_clears_the_original_failure() {
        let rt = runtime();
        let check = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":"npm test"}));
        let mut evidence = CommandEvidence::default();
        let failure = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":1,"stdout":"","stderr":"failed",
                "dropped_bytes":0,"truncated":false
            })),
        };
        evidence.observe(&rt, &check("failed"), &failure).await;
        evidence
            .observe(
                &rt,
                &check("retry"),
                &result("\n> test\n> node --test\n", Some(42), false),
            )
            .await;
        let poll = call("done", WRITE_STDIN_ID, json!({"session_id":42,"chars":""}));
        let report = "\n﹣ offline (1ms) # SKIP\nℹ tests 1\nℹ suites 0\nℹ pass 0\nℹ fail 0\nℹ cancelled 0\nℹ skipped 1\nℹ todo 0\nℹ duration_ms 5\n";
        evidence
            .observe(&rt, &poll, &result(report, None, false))
            .await;
        assert!(evidence.needs_review());
        assert_eq!(evidence.empty_reports().len(), 1);
        assert_eq!(evidence.history().failed.len(), 1);
        assert!(evidence.history().fresh.is_empty());
    }

    #[tokio::test]
    async fn package_test_failure_survives_a_turn_until_the_matching_test_is_rerun() {
        let rt = runtime();
        let mut first = CommandEvidence::default();
        let test = |id, cmd| call(id, EXEC_COMMAND_ID, json!({"cmd":cmd}));
        let failed = ToolOutcome::Completed {
            output: ToolOutput::inline(json!({
                "alive":false,"exit_code":1,"stdout":"","stderr":"assertion failed",
                "dropped_bytes":0,"truncated":false
            })),
        };
        let cmd = "npm run test -- unit";
        first.observe(&rt, &test("fail", cmd), &failed).await;
        assert!(first.needs_review());
        assert_eq!(first.history().failed.len(), 1);

        let pass = result("passed", None, false);
        let mut next = CommandEvidence::continuing(first.history());
        next.observe(&rt, &test("other", "npm run test -- integration"), &pass)
            .await;
        assert!(next.needs_review() && next.has_prior_failure());
        next.observe(&rt, &test("retry", cmd), &pass).await;
        assert!(!next.needs_review());
        assert!(next.history().failed.is_empty());
    }

    #[tokio::test]
    async fn review_requires_a_complete_noninteractive_test_report() {
        let rt = runtime();
        let text = "\n----------------------------------------------------------------------\nRan 0 tests in 0.000s\n\nOK\n";
        let cmd = "python3 -B 'some directory/arbitrary.py'";
        for (args, review) in [
            (json!({"cmd":cmd}), true),
            (json!({"cmd":cmd,"session":{"kind":"pipe"}}), false),
            (json!({"cmd":cmd,"session":{"kind":"tty"}}), false),
            (json!({"cmd":"cat report.txt"}), false),
        ] {
            let mut evidence = CommandEvidence::default();
            let launch = call("check", EXEC_COMMAND_ID, args);
            evidence
                .observe(&rt, &launch, &result(text, None, false))
                .await;
            assert_eq!(evidence.needs_review(), review);
            assert_eq!(evidence.issue(), Some(EMPTY_TEST_REPORT_NOTICE));
            assert_eq!(evidence.reserve_review_step(), review);
            assert_eq!(evidence.tests().len(), usize::from(review));
        }
        let mut evidence = CommandEvidence::default();
        let launch = call("check", EXEC_COMMAND_ID, json!({"cmd":cmd}));
        evidence
            .observe(&rt, &launch, &result(text, None, true))
            .await;
        assert!(!evidence.needs_review());
        assert!(evidence.issue().is_none());
    }

    #[tokio::test]
    async fn an_unavoidable_review_reserves_a_step_only_after_processes_settle() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let check = |id| call(id, EXEC_COMMAND_ID, json!({"cmd":"cargo test"}));
        evidence
            .observe(
                &rt,
                &check("empty"),
                &result(&format!("{START}{END}"), None, false),
            )
            .await;
        assert!(evidence.reserve_review_step());
        evidence
            .observe(&rt, &check("retry"), &result("", Some(41), false))
            .await;
        assert!(evidence.needs_review());
        assert!(!evidence.reserve_review_step());
        let poll = call("poll", WRITE_STDIN_ID, json!({"session_id":41,"chars":""}));
        evidence
            .observe(&rt, &poll, &result("passed", None, false))
            .await;
        assert!(evidence.reserve_review_step());
        assert!(!CommandEvidence::continuing(evidence.history()).reserve_review_step());
    }

    #[tokio::test]
    async fn command_exits_outlive_full_captures_and_empty_suite_notices() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let last = MAX_PENDING as u64 + 1;
        for id in 1..=last {
            let launch = call(
                &format!("launch-{id}"),
                EXEC_COMMAND_ID,
                json!({"cmd":"check"}),
            );
            evidence
                .observe(&rt, &launch, &result("", Some(id), false))
                .await;
        }
        assert_eq!(evidence.pending.len(), MAX_PENDING);
        let empty = call("empty", EXEC_COMMAND_ID, json!({"cmd":"check"}));
        evidence
            .observe(&rt, &empty, &result(&format!("{START}{END}"), None, false))
            .await;
        assert_eq!(evidence.issue(), Some(EMPTY_TEST_REPORT_NOTICE));
        assert_eq!(evidence.pending.len(), MAX_PENDING);
        for id in 1..last {
            let poll = call(
                &format!("poll-{id}"),
                WRITE_STDIN_ID,
                json!({"session_id":id}),
            );
            evidence.observe(&rt, &poll, &result("", None, false)).await;
        }
        assert!(evidence
            .verdict()
            .unwrap()
            .contains(&format!("session_id={last}")));
        let poll = call("last", WRITE_STDIN_ID, json!({"session_id":last}));
        evidence.observe(&rt, &poll, &result("", None, false)).await;
        assert!(!evidence.unsettled());
        assert!(evidence.issue().is_some());
    }

    #[tokio::test]
    async fn rejected_calls_cannot_mask_a_launch_or_settle_it() {
        let rt = runtime();
        let mut evidence = CommandEvidence::default();
        let launch = call("launch", EXEC_COMMAND_ID, json!({"cmd":"work"}));
        let rejected = ToolOutcome::Rejected {
            code: "denied".into(),
            message: "denied".into(),
        };
        evidence.observe(&rt, &launch, &rejected).await;
        assert!(!evidence.unsettled());
        evidence
            .observe(&rt, &launch, &result("", Some(8), false))
            .await;
        let poll = call("poll", WRITE_STDIN_ID, json!({"session_id":8}));
        evidence.observe(&rt, &poll, &rejected).await;
        assert!(evidence.verdict().unwrap().contains("session_id=8"));
        evidence.observe(&rt, &poll, &result("", None, false)).await;
        evidence
            .observe(&rt, &launch, &result("", Some(8), false))
            .await;
        assert!(!evidence.unsettled());
    }

    #[tokio::test]
    async fn interleaving_and_replaying_a_poll_preserves_the_complete_report() {
        let rt = runtime();
        let mut reports = CommandEvidence::default();
        let start = call(
            "start",
            EXEC_COMMAND_ID,
            json!({"cmd":"./suite --exact name"}),
        );
        reports
            .observe(&rt, &start, &result("", Some(1), false))
            .await;
        let poll = call("read", WRITE_STDIN_ID, json!({"session_id":1}));
        for _ in 0..2 {
            reports
                .observe(&rt, &poll, &result(START, Some(1), false))
                .await;
        }
        let other = call("other", EXEC_COMMAND_ID, json!({"cmd":"b"}));
        reports
            .observe(&rt, &other, &result("unrelated output", Some(2), false))
            .await;
        assert!(reports.issue().is_none());
        assert!(!reports.needs_review());
        let last = call("end", WRITE_STDIN_ID, json!({"session_id":1,"chars":""}));
        reports.observe(&rt, &last, &result(END, None, false)).await;
        assert_eq!(reports.issue(), Some(EMPTY_TEST_REPORT_NOTICE));
        assert_eq!(reports.pending.len(), 1);
        assert!(reports.pending.contains_key(&2));
        assert_eq!(
            reports.empty_reports(),
            &BTreeSet::from([ModelToolCallId::new("end")])
        );
        assert!(reports.needs_review());
        let other_end = call("other-end", WRITE_STDIN_ID, json!({"session_id":2}));
        reports
            .observe(&rt, &other_end, &result("", None, false))
            .await;
        assert!(reports.needs_review());
        assert!(!reports.unsettled());
    }

    #[tokio::test]
    async fn closing_stdin_breaks_test_evidence_even_if_exit_arrives_on_a_later_poll() {
        let rt = runtime();
        for (args, passive) in [
            (json!({"session_id":7,"close_stdin":false}), true),
            (json!({"session_id":7,"close_stdin":true}), false),
            (json!({"session_id":7,"chars":"","close_stdin":true}), false),
            (
                json!({"session_id":7,"chars":"data","close_stdin":true}),
                false,
            ),
        ] {
            let mut evidence = CommandEvidence::default();
            let run = call("start", EXEC_COMMAND_ID, json!({"cmd":"pytest -q"}));
            evidence
                .observe(&rt, &run, &result("", Some(7), false))
                .await;
            let input = call("input", WRITE_STDIN_ID, args);
            evidence
                .observe(&rt, &input, &result("", Some(7), false))
                .await;
            assert!(evidence.unsettled());
            let done = call("done", WRITE_STDIN_ID, json!({"session_id":7}));
            evidence
                .observe(&rt, &done, &result("1 passed in 0.01s", None, false))
                .await;
            assert!(!evidence.unsettled());
            assert_eq!(
                evidence
                    .history()
                    .fresh
                    .contains(&list_identity("pytest -q")),
                passive
            );
        }
    }

    #[tokio::test]
    async fn partial_or_interactive_reports_and_unrelated_tools_do_not_warn() {
        let rt = runtime();
        let text = format!("{START}{END}");
        let mut reports = CommandEvidence::default();
        let fake = call("fake", "outside/tool", json!({"cmd":"first"}));
        reports
            .observe(&rt, &fake, &result(&text, None, false))
            .await;
        let first = call("first", EXEC_COMMAND_ID, json!({"cmd":"a"}));
        reports
            .observe(&rt, &first, &result("", Some(1), true))
            .await;
        let second = call("second", EXEC_COMMAND_ID, json!({"cmd":"b"}));
        reports
            .observe(&rt, &second, &result("", Some(2), false))
            .await;
        for (id, chars) in [(1, ""), (2, "input"), (3, "")] {
            let poll = call(
                &format!("poll-{id}"),
                WRITE_STDIN_ID,
                json!({"session_id":id,"chars":chars}),
            );
            reports
                .observe(&rt, &poll, &result(&text, None, false))
                .await;
        }
        assert!(reports.issue().is_none());
        assert!(reports.pending.is_empty());
    }
}
