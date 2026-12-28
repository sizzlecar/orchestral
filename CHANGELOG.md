# Changelog

## [0.6.0]

### Generic Agent

- Draft review distinguishes fresh observations from pre-edit results.
  The reviewer can see an exact test retry after a compact Git status
  query in the same scope. The combined output supplies context without
  clearing previous failures or satisfying a required standalone command.

- Review can now distinguish a passing rerun from proof that a previously
  failing assertion passed unchanged. This covers complete, focused Cargo
  reports when the next primary-workspace edit removes the reported line.
  A requested expectation change can still be reported accurately. The
  reviewer receives a flag without additional source text. Other suites,
  ambiguous locations and edits outside the bounded comparison are not covered.
  Finish interrupted Runs using the original binary and configuration before
  upgrading. Edit receipts and the review evidence contract have changed.

- A command started with an open pipe can now receive EOF via
  `write_stdin` with `close_stdin: true`. The same call can send the last
  bytes. Empty polls keep the pipe open. Closing a pipe uses the original
  command's permissions and cannot count as passive test observation.
  Finish interrupted runs with the previous binary before upgrading the
  command tool contract.

- After an edit in a later turn, rerunning the same command must still
  cover the original named tests to skip draft review. This applies to
  recognized Cargo and verbose unittest reports, including a retry after
  read-only checks. Complete verbose Python test discovery reports now
  retain the tests that ran, including suites that start with assertion
  failures. Deleting or replacing a test can trigger review even when the
  command now exits successfully. Discovery cannot clear a focused failure.
  Checkpoints combine unresolved selections and use
  `GenericTestSelection::ReviewRequired` when a bounded merge is impossible.
  Finish interrupted Runs with the prior binary before upgrading
  to review evidence v17. Review distinguishes current results from the earlier
  selection when only the latter is stale.

- A redundant rewrite elsewhere in a patch no longer blocks a repeated
  edit uniquely located between two real changes. The surrounding spans
  must still be unique, ordered and disjoint. Finish interrupted Runs on
  the previous binary before switching patch planning contracts.

- Session recall shows the Host's verification notice in place of a
  withheld answer, including search previews and JSON pointer reads.
  Original drafts remain available in the journal for auditing. Previously
  recorded tool results are unchanged. Finish interrupted Runs with the
  prior binary before upgrading to session read contract v3.

- Direct session reads fit the requested UTF-8 content to the actual encoded
  response, including JSON escaping and cursor metadata. Ordinary reads
  request 2,560 bytes. Explicit reads can use more within the Host, CLI
  inline and 16 KiB ceilings. Finish interrupted Runs with the prior binary
  before upgrading to the new session page contract.

- After an edit, rerunning a command with fewer or different named tests
  keeps the original selection pending for review in the same Run. This
  covers recognized Cargo and verbose unittest reports, including delayed
  background results. Additions can be verified directly for selections
  of up to 256 cases. Larger selections require an exact match to skip
  review. Finish interrupted Runs with the prior binary before upgrading
  to review evidence v12.

- Session searches now show the first matching part of a long payload.
  Use the optional `match_offset` as `offset` without a JSON pointer to
  read from that match. The offset counts bytes in the readable record.
  Finish interrupted Runs with the prior binary before upgrading. SDK
  callers constructing `SessionReadHit` must supply the new optional field,
  and strict readers must be updated before consuming new search receipts.

- On follow-up, a summary of observations from before a user correction
  no longer takes priority over later tool results from that Run. This
  includes summaries saved after the correction. History and token limits
  are unchanged. Finish interrupted Runs with the old binary before
  upgrading to context projection v21.

- When an answer is withheld after a test check, the CLI and session
  journal distinguish an explicit rejection from a review timeout,
  interrupted stream, output limit, invalid verdict or skipped review.
  Unverified replies still do not count as successful deliveries.

- In a follow-up, a complete named test report after read-only checks
  can refresh the same previously passing command in the same scope.
  Earlier failures and incomplete test selections still require review.
  Finish interrupted runs on the previous binary before upgrading the
  review evidence contract to v10.

- When a previous test failure is unresolved and a later check has
  visible results, the reply reviewer compares each claim with the
  command it names. A separate passing check still cannot clear the
  earlier failure.

- After an edit, a successful Cargo package run can refresh an earlier
  passing filter when every selected test and executable still matches.
  A missing, renamed or additional match still needs review. Finish
  interrupted runs on the previous binary before upgrading the review
  evidence contract to v9.

- The agent can reserve time to answer and review when a previously
  failing Cargo integration test passes in a full target and a second
  target fails in the same command. Both failures stay on record.
  Reviews can use earlier output from that process if it is still visible
  and fits the budget. Results from before an edit cannot verify the
  edited version. Finish interrupted runs on the original binary before
  upgrading the review evidence contract to v8.

- Parallel Cargo checks can report that they are waiting for a package
  cache or build directory lock. These notices at the start of a build
  no longer hide a complete passing retry from the agent. The same test
  name and executable must still match. Finish interrupted runs on the
  previous binary before upgrading the review evidence contract to v7.

- Foreground commands that keep printing can wait up to 120 seconds for
  exit. After 60 seconds of silence the agent regains control. Background
  sessions, interactive input, explicit delays and later polls keep their
  own limits. Finish interrupted runs with the previous binary before
  switching to command planner v18.

- A complete, broader Cargo or verbose Python unittest recheck can resolve a
  single named failure within a Run without an extra model request. An edit
  invalidates the evidence for that case. Partial, skipped, or mismatched
  results still need review. Finish interrupted Runs on the previous binary
  before upgrading the review contract.
- Cargo retries now track the full test name reported by libtest for a
  short filter or `-- --exact`. A renamed sibling cannot clear an observed
  failure just because the same command succeeds.

- Reject the whole tool batch before any write when a command has invalid
  session controls, a blank or NUL-containing command or directory, or a
  missing required escalation reason. A corrected retry can run without
  repeating earlier writes. Finish interrupted runs with the previous
  binary before upgrading the command planner to v17.

- When the latest session timestamps tie, `resume --last` asks for a session ID
  before sending any follow-up or writing to either conversation.

- Keep step and test reminders within the observed input budget. Temporary
  reminders expire before the next decision. Finish interrupted runs with
  the previous binary before upgrading. Completed sessions retain their
  history. Recheck earlier test results after the planning contract changes.

- When checking a reply about failed tests, include a matching retry after
  Cargo formatting and bounded excerpts from the same failed report already
  read this turn. Keep the initial failure and account for the extra evidence
  before dispatching the existing review.
- Reserve the last model step for mandatory reply review after an empty
  or mixed test report, once all commands have settled. The preceding
  step can deliver a draft without spending the remaining budget on
  optional tools. Failed or stale checks alone still allow a retry.
- Check replies about failed or empty tests even when the first invocation
  starts with a test followed by other commands using `&&`. Track a failed
  list by the full command. Keep mixed reports visible for review and
  allow individual results to be described accurately.
- SDK clients constructing `GenericModelContextTrace` literals must also set
  `ambiguous_test_reports` and `reserve_review_step` (defaulting to an empty
  set and false on older serialized traces).
  Finish interrupted Runs with the original binary before switching versions.

- Keep a broader test report visible to reply review after an empty
  selection, failed check or edit, even when another command follows
  the tests with `&&`. Earlier failures take priority. If the optional
  report exceeds the review budget, use the original receipts alone.

- On Unix the command tool can tell the agent when PATH has only
  `python3` or `nodejs` in place of the usual short name. This hint
  never rewrites the command. Finish interrupted Runs on the original
  binary and environment before changing tool descriptions.

- Let the default reviewer distinguish a passing test suite from a
  later failure in the same shell command. Keep the nonzero exit and
  prior failures intact. The optional context never replaces the primary
  test records.

- Reserve up to 2,048 output tokens for the single test-result review.
  This includes any reasoning the provider counts before returning a verdict.
  Smaller model, context, Run and cost limits still apply. A truncated
  verdict still withholds the draft. Finish interrupted tool Runs on the
  original binary before upgrading.

- Ask the agent to choose checks that expose the reported bug and look at
  callers when local tests miss it. When failed or stale tests remain close
  to the model step limit, remind the agent to allow time for reply review.
  The limit and available actions stay unchanged. Finish interrupted Runs
  on the original version before switching to context projection v18.

- Show a later successful command beginning with the same test followed
  by `&&` to an already pending reply review. The combined output can
  support an accurate report, but does not clear the recorded failure
  or replace an explicitly required command.

- Show absolute source line numbers for eligible `file_read` pages in the
  OpenAI-compatible default text format. Journals and edit inputs retain
  the original bytes. The text encoding and its recovery identity changed.
  Complete interrupted Runs on the original binary before upgrading.

- Preserve the latest summary from the preceding Run when recent tool
  output competes for space on follow-up. The request, answer, history
  count and token limits still take priority. The context projection
  changed to v17. Finish interrupted Runs on the original version
  before upgrading.

- Wait for a recorded exit for every noninteractive command before delivering
  a default reply. A missing exit leaves the Run incomplete. Check existing
  effects before retrying.
- Buffer reply text when using `--verify`. Rejected drafts remain available
  in the journal and partial delivery without being published as ordinary
  output events. Successful replies arrive once the Host has checked them.

- Report empty suites to the model even when the report spans multiple
  command results or is stored as an artifact. The optional checkpoint field
  `GenericModelContextTrace.empty_test_reports` preserves the request during
  recovery. Existing records default to an empty set. Rust callers creating a
  trace directly can initialize the field with `Default::default()`.

- Recognize Python unittest's `NO TESTS RAN` result for a complete report
  with zero tests. Resume interrupted runs on their original binary before
  upgrading because command previews and verification have changed.
- Surface an empty test report in the delivery issues, stderr and terminal
  history even without `--verify`. For recognized direct test commands,
  use at most one additional tool-free model request within the existing
  budget to check the draft against the results. Withhold an unconfirmed
  draft. Explicit verification remains independent of this review.
  The new draft review checkpoint events require an updated runtime.
  Complete interrupted work on the original version before upgrading.

- Include direct package test commands such as `npm test`, `npm run test`,
  `pnpm test`, `yarn test` and `bun test` in the default draft review.
  A failed check or an edit after a successful check can trigger review.
  A passing run of a different command cannot clear that check's failure.
  Preserve failures across silent optional npm retries and recognize empty
  or skipped Node test reports following standard npm test banners.
  Finish interrupted runs on the original version before upgrading.
- Ask the model to overlap independent slow checks when safe, collect each
  exit and keep dependent commands sequential. The default instructions have
  changed. Resume interrupted runs with their original configuration.
- Guard against repeating interrupted commands when a retry explicitly names
  the default directory with `.`.

- Check complete test reports up to 1 MiB across both streams and all polls,
  matching the default CLI output budget. This also changes command previews.
  Resume interrupted runs with their original binary before upgrading.

- Record a rejected verification draft and its Host verdict together. Follow-up
  turns and summary inputs use the verdict. Keep the original answer available
  for inspection. Back up sessions before upgrading because older versions
  cannot read the new `run_output_unverified` record.

- Preserve command exits separately from tool dispatch in compacted sessions.
  Model-assisted handoffs retain recent process observations with source
  ranges even when the generated text omits them, within the available budget.
  This changes both summary contracts. Complete interrupted Runs using the
  original binary and configuration before upgrading.

- Resolve defaults and model overrides in memory. Concurrent clients can use
  different endpoints with one read-only configuration file. Existing generated
  configuration files are left untouched.

- Disable automatic Python bytecode writes and isolate explicit compilation
  by default in sandboxed commands. Separate imports inside one build script
  now see equal-size source updates with unchanged timestamps.
  Direct Python launches in Unix sandboxes can reuse the installed cache for
  top-level standard library modules when the library is outside workspaces
  and already readable as a runtime dependency. This uses a temporary link,
  grants no additional access and leaves workspace imports isolated.
  Complete pending Runs with the previous version before upgrading because
  the command planning contract changed.

- Surface conventional documentation names from the primary workspace so the
  Agent can inspect relevant contracts before changing behavior. This check
  reads file metadata only. Disable automatic instruction discovery or select
  explicit project references to skip it.

- Return explicitly sized first file reads and artifact pages inline up to
  64 KiB on large model windows, including JSON escaping and metadata.
  Ordinary command output, implicit page sizes and configured limits retain
  their existing budgets. This changes the recovery contract for affected
  sessions. Finish pending runs with the previous binary before switching.

- Preserve supported Cargo development and test debug settings and the incremental build switch in local Agent commands.
- Set `agent.project_references` in a project-specific configuration to include
  selected workspace documents as reference data on each request. This is
  off by default. The Host takes a bounded snapshot at startup.
- Require a specific verification command with `--verify`. A check must finish
  successfully in the primary workspace after the last potentially mutating
  action. Missing, stale and failed checks leave a partial answer and a nonzero
  exit in one-shot mode. Complete standard Rust test reports with
  only empty or entirely ignored suites also leave the Run incomplete (`verification_empty`).
  Complete, flat Node.js spec and TAP 13 reports with zero tests or only
  skips and passing TODO entries also withhold verification when individual
  results and totals agree.
  Standard pytest reports with only skips and expected failures also
  withhold delivery when progress and counts match. For quiet or mixed
  output, the optional bundled `examples/verify_pytest.py` checks actual
  test events in a single invocation. Finish pending runs on the previous
  binary before switching, even without `--verify`.
  Python `unittest` reports with zero tests or only skips and expected
  failures also withhold delivery when progress agrees with the summary.
  This includes verbose method descriptions and quiet reports in which
  every test is an expected failure. Verbose reports can include both named
  setup skips and skipped methods. Python 3.9 can display a mix of passed
  and skipped subtests as one skipped method.
  For a specific test, use a command that fails when the test is missing or skipped.
  The optional bundled example `examples/verify_unittest.py` checks passing
  test and subtest events directly.
- Track earlier stderr in command polls and account for Python reports
  before warning about empty Rust tests. Finish interrupted Runs with
  their original version before upgrading, including those without `--verify`.
- Close standard input for ordinary commands. Explicit input pipes and
  interactive terminals remain available. Running commands now return guidance
  for waiting until exit. Failed commands surface recurring diagnostics alongside
  the output tails. If a running command's earlier output is stored, search
  that snapshot with `artifact_read`. Polling returns only new output.
- Reuse a directory result as a search root. Keep line context for matches at
  page boundaries and distinguish file metadata revisions from content digests.
- Reject a batch containing a truncated edit before applying its other changes.
  After a denied approval, limit the rest of that Run to dedicated read-only
  tools. Keep an unconfirmed MCP write pending for reconciliation if its reply
  is lost or invalid.
- Keep completed turns together when the previous checkpoint confirms the
  exact model input, configuration and tool definitions and the recorded usage
  fits the history allowance. A session without that checkpoint still uses
  ordinary selection. Hard token and cost limits are unchanged.
- Preserve the latest user instruction when fitting history to the model's
  context. Reuse previously read lines only while the exact text from the same
  revision is visible. Partial reads identify where to continue.
- Allow one budgeted, text-only follow-up when output is cut off after collecting
  tool evidence, including when the model produced no visible answer. Protect
  completed checkpoints from late control commands.

### CLI and sessions

- Use `orchestral doctor` to inspect profiles and `--profile` or `/model` to
  select one. Custom `--base-url` endpoints default to unauthenticated access.
  Use `--api-key-env` to provide a key explicitly. Remove `--no-auth` from scripts.
- Use `--input-mode none` for unattended tasks. The default accepts replies only
  from a terminal. For a trusted pipe, pass the initial prompt as an argument
  and choose `--input-mode interactive`.
- On phones, switch between the current conversation and the previous or pinned
  session below the composer. Browse all three agent types together and keep
  drafts separate. Improve history pagination and scroll position during
  streaming. Wide screens retain the split view.

### SDK and recovery

- Back up local session data before upgrading. The official 0.5.0 CLI
  rejects new session origin fields after a built-in Agent conversation is
  written by 0.6.0. Use 0.6.0 to reopen these sessions after a rollback.

- Update Rust struct literals for `GenericAgentConfig` with `verification`
  and for `SessionOrigin` with `backend`, `model_profile`, `reasoning` and
  `permissions`. Set optional fields to `None` when unused.
- Finish pending Runs with their original build before upgrading. Changes to
  tool schemas and context projection can prevent resuming unfinished work.
  Preserve the session journal when reconciling an uncertain action.

## [0.5.0]

### Sessions and interaction

- Add the Claude Code connector: discover and observe local sessions, send idempotent
  text input to existing terminals, and control Host-owned streaming sessions. Existing
  terminals retain native peer-message provenance; `serve --claude-approvals` enables
  their tool approvals without treating peer messages as user authorization.
- Discover running Orchestral terminals in the PWA under the same user configuration.
  The terminal and browser share messages, approvals, cancellation, and one execution
  owner. Reopen pre-upgrade terminals with `orchestral resume --last` to enable discovery.
- Rework the TUI around terminal scrollback and an inline input viewport. Display
  provider-supplied reasoning summaries, live process output, and asynchronous process
  polling without blocking queued input. Add permission presets, `/loop`, scheduling
  tools, and bounded session `/goal` continuation with pause, resume, and status controls.
- Open the PWA on Codex with Codex, Claude Code, and Orch tabs and the two newest
  sessions in independent panes. Load recent history first, preserve scroll position
  when loading older messages, and retain session drafts across pane switches.
- On phones, compact session headers and share one bottom composer between the panes.
  Keyboard entry expands the selected session; closing the keyboard restores both panes.
- Refresh the public website with the new session controls, Homebrew and Cargo install
  commands, and stable-release guidance that remains useful when metadata cannot load.

### Context and model reliability

- Resolve context and output capacity from model metadata instead of imposing fixed
  128K input and 4096-token output defaults. Explicit Host ceilings remain supported.
  Refresh Gemini metadata in the background and preserve native continuation state.
- Add model-assisted context summaries with bounded attempts and deterministic fallback.
  Preserve inspection receipts, recent tool outcomes, corrections, and artifact recall
  across compaction and recovery. Avoid permanently pinning retained-artifact records
  or repeatedly compacting unchanged history after a failed soft compaction attempt.
- Bound Gemini response-header waits separately from stream inactivity, discard failed
  connections, and report stalled streams after partial output. Improve context-size
  estimation for image input and keep retries bounded without repeating completed tools.
- Scope resumed input queues to the unfinished Run and add `/queue clear` and unsent
  message dismissal so cancelled historical input does not reappear as pending work.

### SDK, configuration, and recovery compatibility

- This pre-1.0 minor release changes public Rust construction APIs. `AgentConfig`
  context/output ceilings are now `Option<u64>`; `AgentCompactionConfig` adds `strategy`,
  `working_set_tokens`, and `model_timeout_secs`; `ToolsConfig` adds `permissions`.
  Update direct struct literals or use defaults. Existing explicit numeric YAML ceilings
  remain valid; omitted ceilings now follow discovered capacity. Compaction defaults to
  `model_assisted`; use `deterministic_extractive` to avoid summary model calls.
- Connector descriptors add optional `agent_product`; action descriptors add
  `input_channel`; session summaries add optional `input_action`; activities add optional
  `occurred_at_unix_ms`. Model capabilities add optional `max_output_tokens`, and model
  backends may implement `resolve_descriptor`. Update SDK struct literals and handle
  provider-visible reasoning summary events separately from response text.
- Agent Protocol remains v1. Upgrade the Host and embedded PWA together. Retain journals
  before upgrading: unfinished Runs still require compatible runtime/configuration identity;
  the release does not promise transparent recovery of every earlier unfinished Run.

## [0.4.1]

### Fixed

- `mcp add` rejects an existing server name without changing its registration.
  Use `--replace` to replace the entire entry; omitted settings reset to defaults
  instead of retaining the previous environment or permissions.

## [0.4.0]

### Model selection and reasoning controls

- `/model` discovers model IDs from the configured service API while preserving its
  endpoint, authentication, and protocol settings. Explicit profile selection remains
  available through `/model profiles`; model and reasoning switches retain session history.
- `/reasoning`, `--reasoning`, and model profiles support provider-defined effort names
  without a client release, preserving their spelling through discovery and requests.
  Missing capability metadata no longer produces an invented menu of supported efforts;
  explicit values can still be submitted for the service to validate.
- Default omits reasoning controls, `none` requests an explicit effort, and `on`/`off`
  control binary thinking. Use `effort:on`, `effort:off`, or `effort:default` for literal
  provider efforts that share those names.
- Native Codex choices follow its model catalog and configured defaults. Unknown effort
  names remain intact, and missing catalog metadata leaves optional controls for native
  validation rather than selecting fixed fallback models or effort levels.
- Web forms can clear optional model and reasoning selections back to the provider default
  without weakening required sandbox or approval settings.

### Runtime and Web reliability

- Live session updates and reconciliation continue after the dialog that started them
  closes. A recovered session clears superseded error messages while retaining genuinely
  new failures and the original history.
- Process sessions wait for both stdout and stderr readers to finish before reporting
  completion. Poll deadlines preserve unread output, and session cleanup stops its readers.

### Distribution and compatibility

- Published-release checks exercise public installers and startup of the installed CLI,
  including onboarding against a local fixture service without paid model calls.
- The SDK adds optional `AgentConfig.reasoning` and extensible reasoning preference types.
  Direct `AgentConfig` struct literals need the new field or a `Default` update; existing
  serialized configuration remains valid. Explicit reasoning controls participate in request
  and unfinished-run recovery identity; an omitted control preserves the default identity.
- OpenAI discovery adds `DiscoveredModel.reasoning`. Downstream code constructing this public
  struct directly must supply `reasoning: None` when capabilities are unknown, or provide the
  declared capabilities. Existing model IDs and context-capacity metadata retain their meanings.
- Agent Protocol remains v1. Native Codex validates model/effort combinations; an HTTP effort
  named `ultra` does not imply Codex's native preset or multi-agent behavior.

## [0.3.1]

The v0.3.0 tag remains an unpublished candidate; v0.3.1 includes the changes below.

Pre-1.0 Agent Foundation release, replacing the workflow-first architecture in 0.2.

### Compatibility

- Updated the transitive ChaCha20 dependency to 0.10.2 so the Google Cloud authentication RNG's SSE2 path does not require SSE4.1 instructions on older x86 processors.

### Local startup and interaction

- Independent CLI sessions can run in the same workspace while retaining exclusive control of each conversation and read-only access to legacy history.
- Context-capacity recovery can reduce output reservation without discarding required first-turn instructions; the reduced budget survives checkpoint recovery.
- After an output-only capacity retry succeeds, new tool observations can use the released context space. Input ceilings learned from input reduction and cumulative Run limits remain enforced.
- Accepted Host cancellation takes precedence when a model stream concurrently returns an error, EOF, or completion.
- `doctor` validates model profile options through the same adapter construction as startup.
- `file_edit` supports atomic batches of independent edits to one file.
- OpenAI-compatible tool results default to a single string with typed metadata and verbatim fenced multiline fields, avoiding YAML presentation indentation in source text. Explicit JSON, YAML, and text-part array encodings remain available; encoding changes invalidate unfinished Run recovery identity.
- Generated configuration is published atomically and isolated by content, preventing concurrent terminals from reading partial configuration or overwriting each other's model connection.
- Nested context compaction records the live source intervals it consumed, keeping checkpoint provenance disjoint when newer summaries have replaced older records.
- Model discovery uses declared serving capacity to bound context planning. The TUI distinguishes estimated and reported input tokens, preserves unknown limits, and clears stale recovery and acceptance messages on progress.
- Empty TUI sessions show the Orchestral logo, running version, selected model, and workspace.
- During a run, Enter queues input for the next model call. `/queue` edits or withdraws pending messages; Alt+Enter explicitly interrupts generation to steer. Queue commands and consumption survive journal replay.

### Breaking changes and upgrade notes

- The `orchestral` root command starts an Agent turn or an interactive TUI. The old
  `run` and `scenario` entry points and their configuration formats have been removed.
- SDK integrations use `AgentController`, `AgentClient`, and `AgentRunHandle` with
  Agent Protocol Run/Session contracts. Rework integrations using the old application
  builder, Planner loop, or Action extension protocol; see `examples/agent_session.rs`.
- Start from `configs/orchestral.cli.yaml` and transfer the intended provider, workspace,
  MCP, and Skill settings. Select a provider/model profile explicitly when a particular
  configuration is required. Project instructions and Skills do not expand Host permissions.
- Retain existing journals before upgrading. The old 0.2 Planner state has no automatic
  migration to Agent Foundation journals. Foundation recovery checks runtime/configuration
  identity and rejects incompatible unfinished Runs; it does not silently rerun them.
- Repository-local personal MCP settings, business-specific Skills, the vendored spreadsheet
  bundle, obsolete Python extensions, and one-off development prompts/verifiers were removed.
  Install project-specific resources in your own workspace when needed.

### Added

- Provider-neutral Model → Tool/Workflow → Model execution with versioned Agent, Model,
  Tool, Skill, and MCP contracts and an optional Run-owned Plan/DAG strategy.
- Host-owned permissions, exact approval capabilities, Tool Effect journaling, bounded
  process execution, artifacts, and conservative recovery of uncertain effects.
- Filesystem Run/Session/checkpoint storage, session discovery and continuation, traceable
  context compaction, original-record recall, and project instruction discovery.
- OpenAI-compatible and Gemini-native model adapters; native Codex integration and an ACP
  connector for SDK hosts.
- TUI session/model selection, Unicode editing, file completion, approval/input handling,
  tool evidence, and session/context inspection.
- Embedded Dioxus/WASM PWA with HTTP/SSE control, device pairing or gateway JWT authentication,
  shared session coordination, and optional private R2 attachments.
- A pinned 20-task coding repair suite with independent grading, plus a Harbor adapter for
  native unattended CLI runs in Docker task environments.
- Linux/macOS/Windows CI, WASM and browser checks, and a tag-triggered workflow that prepares
  release archives, SHA-256 files, and a GitHub Release draft.
- A separate distribution workflow for published stable releases, with verified Cargo packages,
  Homebrew formula generation, and public installation checks. See `RELEASING.md` for the
  registry and tap prerequisites; preparing a draft does not publish these channels.

- `--base-url`, `OPENAI_BASE_URL`, explicit keyless local connections, optional model
  discovery, and `doctor` configuration/connection diagnostics without generation calls.
- Shell and PowerShell installers with version selection, SHA-256 verification, user
  installation paths, and upgrade support; public website at `orch.pandaailabs.com`.
- Native Windows x64 packaging, PowerShell shell selection, and process-tree supervision.
  Native shell commands use exact Host approval; unsupported sandbox requests fail before launch.

### Reliability fixes

- Retry transient failures before model content arrives, retaining reported usage from
  usage-only retry attempts while respecting strict cumulative budget constraints.
- Handle structured model context-capacity rejections before content arrives with bounded
  retries and a smaller, durable input budget. Recovery reprojects committed context without
  repeating completed tool effects; `agent.context_recovery.max_retries` controls retries.
- Preserve recent tool outcomes and process state during compaction, including results
  that would otherwise disappear behind long output or repeated inspection.
- Merge live summaries across superseded journal records while retaining original-source
  identity, historical replay, user corrections, and protected effect/artifact boundaries.
- Separate model-visible tool output allowances from execution capture limits. Large collected
  results can be read through `artifact_read` using a reference and byte cursor; the Host resolves
  and verifies their Session-scoped metadata. Complete observed pages preserve file-read version
  evidence. The explicit-metadata Artifact reader remains available to SDK Hosts.
- Preserve failing upstream pipeline status by default with Bash/Zsh `pipefail`. Select
  `tools.exec.pipeline_exit_status: native` when native shell pipeline semantics are intended.
- Isolate Run temporary storage, aggregate process waits, yield to Steer, and finish process
  cleanup before completion or cancellation. Harbor aborts verification when timeout cleanup
  cannot be confirmed.
- Honor container command settings and proxy environment variables; account for Gemini
  thinking and server-side tool token usage.
- Reconcile native and controlled session history using stable identities and causal anchors;
  avoid duplicate image messages and stale or misrouted approval requests.

### Current limits

- Single-Agent foundation; goal compilation, task brokering, and multi-Agent scheduling
  remain outside the runtime scope.
- `DeliveryCommitted` records an output delivery. Independent task verification remains a
  separate concern. Integration tests and small benchmark subsets are not coding quality scores.
- Live model/native Agent checks are opt-in. TUI cross-terminal manual acceptance and full
  end-to-end performance characterization are still incomplete.
- A per-result output allowance does not guarantee that the full model request fits. Recovery
  can still stop when required context cannot fit; process output discarded beyond capture
  limits cannot be reconstructed through Artifact reads.
- Release archives target Linux x86_64 (glibc 2.35+), macOS Apple Silicon/Intel, and Windows x64.
  Native Windows has no filesystem/network sandbox; use WSL for sandboxed commands.
  Native Windows MCP connections use Streamable HTTP; local stdio MCP requires WSL.
  macOS archives are not Developer ID notarized; Windows binaries are not Authenticode signed.

## [0.2.0]

Previous workflow-first release tag. See the repository history for its implementation.
