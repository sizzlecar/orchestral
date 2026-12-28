# User guide

[Back to README](../../README.md)

### Start and switch models

Run `orchestral` directly. Without a project configuration, the CLI chooses a default service from available credentials. Missing credentials for a configured service produce an error. Check the active settings and available profiles with `orchestral doctor`.

Use `--profile` for a single launch. Your project configuration stays unchanged. In a session, use `/model` to switch models or `/model profiles` to browse presets.

| Task | Command |
| --- | --- |
| Inspect project settings and available profiles | `orchestral doctor -C ./project` |
| Select a configured connection and model | `orchestral --profile deepseek-chat` |
| Change the model ID on the current service | `orchestral -m your-model-id` |
| Choose a provider and model ID | `orchestral --backend google -m gemini-2.5-flash` |
| Continue the latest session | `orchestral resume --last "Continue testing"` |
| Start with read-only permissions | `orchestral --permissions read-only` |

Place model and task flags after the subcommand. A profile selects both service and model, so `--profile` conflicts with `--backend`, `--base-url` and `-m`. With only `--backend`, the CLI prefers that service's active or default profile, then a unique profile. If several match, the error lists choices.

`-C` selects the workspace for project configuration and local history. Relative `--config` paths resolve from the invoking directory. For MCP registration, `--server-cwd` selects the server process directory.

On Unix, when the command environment has `python3` without `python` or `nodejs` without `node`, the command tool reports those names to the agent at startup. The hint omits PATH directories and is skipped for relative or empty PATH entries. No program runs during this check. Commands still run as written, and executable names alone cannot guarantee a working installation. Finish interrupted Runs in the original environment before upgrading or switching launchers.

### Default test checks

Describe the goal directly, for example `orchestral "Fix the failure, run the relevant tests and report the results."` The built-in Agent chooses checks based on the task and project. Look at which commands actually ran and what they reported. A successfully delivered reply can still report failing tests.

The built-in Agent must observe an exit code for every noninteractive command it starts, including background checks. A known nonzero exit can be reported as a failure. If a command returned a session and its exit is still unknown when the Agent answers, the Host withholds the draft. The CLI returns a nonzero status with `verification_pending` or `verification_unavailable`. A partial response stays in the journal. Check the workspace before retrying because some changes may already have happened. The Host never reruns a command or polls it on its own. Explicit TTY and open-stdin sessions can end the turn after an observation. All sessions close with the Run.

The built-in Agent records `test_report_empty` when a command exits 0 but a complete test report shows no confirmed passes. A later success leaves the original warning intact.

In default mode, an empty report from a direct test command can trigger one extra request to the same model to check the buffered reply for unsupported pass claims. This uses the Run's existing step, token and cost limits. The reviewer has no tools and cannot rerun commands. A successful review releases the original reply. Rejection, insufficient budget or an unavailable review leaves an unverified draft and a nonzero CLI exit. A model review can make mistakes and cannot prove that a particular test passed.

A recognized noninteractive test command that exits nonzero also triggers review in this Run. The Agent can report the failure or distinguish passing cases from failures. If the review rejects the reply or cannot finish, the CLI saves the draft and reports `verification_failed`. Multiple failures share one review. To clear a failure, start the same command in the same directory with the same permissions after observing the failure. The retry must exit zero with a complete, current capture and no detected empty report. An older background process cannot clear the failure. A regular search with no matches does not trigger this check.

When Python unittest discovers tests automatically, the same command can stop exercising a failing case after an edit. For recognized, complete verbose reports the retry must cover every recorded test, even if the first report had assertion failures. Removing or renaming a case leaves the result subject to review. This check cannot prove that the assertions are unchanged. Quiet output, ambiguous tracebacks and incomplete reports cannot supply these names.

The Agent retains up to 256 case identities per command. A larger selection needs an exact match. When multiple unresolved selections cannot fit together or their full sets are unknown, the Agent keeps the review requirement for that history.

Within one Run, a broader suite can also clear a single failed case. Both executions need complete reports in the same working directory and permission scope. The runtime matches Python verbose unittest results by interpreter options and the fully qualified method. For a Cargo package, it matches the package, test executable, target and full case name. For a single filtered case, the name comes from the libtest report. A short filter can select a different test after an edit. With `-- --exact`, the selected name must match the filter in full. The broader command must run directly and report every selected case passing. Logs over 64 KiB, incomplete results, skips and ambiguous names cannot establish this match.

A complete Cargo integration target or the whole package can cover the original failure. If a named case now passes but a separate test still fails, the Agent reserves its final two model steps for the answer and its review once all commands finish. An isolated failure alone leaves tools available for a retry.

After another edit, the original case must be covered again. A suite following only read-only checks such as `cargo fmt --all -- --check` can refresh a previously observed suite when the terminal test command and its full set of named results match. A later Run retains scoped command digests and any recorded test identities. It requires the same command to clear a failure. Explicit Host verification still requires its specified command.

Direct package test entries include `test` and `run test` with npm, pnpm, Yarn and Bun, plus `npm t` and `npm run-script test`. The full command matters. For example, passing `npm run test -- unit` leaves a previous failure of `npm run test -- integration` unresolved. Install commands, arbitrary script names, shell pipelines and compound commands fall outside this recognition. The command name alone cannot establish that a test ran.

A failing `npm run test --if-present` also triggers review. A zero exit without script output cannot clear an earlier failure. A silent script may also trigger review. The runtime recognizes a standard npm test banner followed by a complete, flat, uncolored `node --test` report on stdout. Additional logs or mixed streams can prevent recognition.

A pending review can also see the result of a successful `&&` chain starting with the same failed or stale check in the same directory and permission scope. For example, after a failed `cargo test`, the Agent might fix the code and run `cargo test && git diff --check`. Only a chain completed in one call with visible output can supplement the review. The combined exit alone cannot prove a test passed, clear the earlier failure, or satisfy an explicit requirement for the standalone test.

When old and current results appear together, the review identifies which observations predate the edit. It can also see an exact retry at the end of a successful chain such as `git status --short && python3 -m unittest`. The directory and permissions must match the earlier check. Only a limited set of checks and short Git status formats qualify. The Agent keeps the earlier failure, drops this extra context on edit, and never treats a late poll of an older process as a new retry.

After a test fails in this turn, a review can also see the latest failed `&&` chain starting with a recognized test in the same directory and permission scope. If a suite passed before a formatter failed, the draft may report those results separately. The chain still failed. This context requires complete output visible in one call and expires on edit. It cannot trigger review, clear failures or displace the primary test records.

For example, suppose the login test failed on the previous turn and only the date test ran on this turn. An accurate reply could say “The date test passed. The login test failed earlier and has not been rerun.” Those results do not establish that all tests passed.

The Agent remembers the identities of direct tests that exited zero with a complete capture and no detected empty report. These records alone never satisfy a required check or trigger review. A read-only follow-up leaves them unchanged. If a later turn edits a file using a built-in editing tool, the earlier results become stale even after a restart. A successful retry clears only the matching command. Where several checks ran, the Agent may still report exactly what it tested and when.

The same review can also trigger when a built-in `file_edit`, `file_write` or `apply_patch` succeeds after a test started in this Run. Even a background check that exits 0 after the edit may have tested older code. Running the same command again in the same directory with the same permissions after the edit clears that stale flag if capture is complete, the exit is zero and no empty report is detected. The reply can also disclose the earlier result and the remaining verification gap. If the review cannot clear the draft, the CLI reports `verification_stale`. Default mode cannot infer which files affect which tests or track arbitrary shell writes.

By default a follow-up inherits unresolved failures and stale checks. While any remain, even an unrelated reply may be buffered and reviewed once per turn. A successful retry as described above clears the corresponding flag. An omitted working directory and an explicit current directory are equivalent. For earlier turns, the private reviewer receives only flags indicating failures or stale checks. The main model still receives ordinary conversation history.

This requires the same session, configuration and resources and an intact matching terminal checkpoint from the preceding turn. Only recorded flags carry over. The Agent cannot reconstruct missing command digests from earlier versions or track every historical success. Before upgrading, back up your sessions and finish active tasks with the original binary. Older builds cannot read checkpoints containing `failed_test_commands` or `fresh_test_commands`.

Recognized noninteractive commands include `cargo test`, a local test binary with `--exact`, pytest, Python test scripts and `node --test`. Reading logs with `cat` or running a compound shell script may only trigger a warning. Review data includes the latest user text, relevant test commands and results, and the draft. When history is compacted, a summary cannot replace the latest instruction or hide earlier results that remain visible since that instruction. The limits are 32 KiB of data, up to 2,048 output tokens including reasoning within the original request, remaining Run, context and cost limits and a 15-second wait. When the input exceeds this limit, the reviewer gets separate excerpts from the start and end of long process streams and a count of omitted bytes. The instruction, draft, commands and recorded statuses stay intact. If the input still cannot fit, the Host withholds the draft. Restarting during a review interrupts the Run without sending the request again. Finish in-progress Runs on the original version before upgrading. When resuming an older session after this upgrade, the changed tool configuration digest prevents prior test markers from carrying over. Recheck any results you rely on.

When the Host reconstructs an empty report across multiple reads or from stored output, it can attach a `test_notice` to the final command result in the current model context. Each command is assessed separately. The user receives at most one warning per Run. This adds no model requests or command executions.

The default warning is best effort. The Host checks complete captures up to 1 MiB across both streams and polls. It tracks at most eight concurrent reports and limits advisory artifact reads to a shared 250 ms per Run. It can miss unavailable, partial or interactive output. A command that prints a saved report can also produce the warning. Silence does not establish that a test ran.

### Optional checks for scripts

Use Orchestral's `--verify` option when a script needs the exit status to depend on a specific command. The model sees that command and the logs record it.

```sh
orchestral --verify 'cargo test' "Fix the failing test"
```

With a required check, the built-in Agent buffers answer text until it has the verdict. A successful reply arrives in `OutputCommitted`. A rejected draft stays in the session journal and in the partial delivery on `RunIncomplete`. It never enters the ordinary output stream. Tool progress is still visible.

With `--verify`, the built-in Agent must run the exact command in the primary workspace after the last potentially mutating tool in this Run. Run in the foreground and omit `session`. A check started before an edit stays stale even if its final status arrives after the edit. Reading a file preserves the result. Other commands and writes can invalidate it. Wait for a terminal exit code of 0. An unverified one-shot task exits with a nonzero status and retains the partial reply. The option grants no additional permissions and never triggers a separate execution. Keep secrets out of the command and supply the same flag when resuming an unfinished Run.

When every reported Rust suite is empty or skips all selected tests (including in `--quiet` mode), `verification_empty` keeps the Run incomplete even if the command exited 0. Check the package, target, test filter and ignored tests. The built-in Host checks standard libtest text across foreground polls, including archived output, up to 1 MiB of combined output. It requires a complete capture. With `2>&1`, stdout may also include standard right-aligned Cargo progress and recognized compiler warnings before Cargo finishes building and starts the tests. Reports with at least one executed test, other output formats, truncated output and larger captures retain the exit-status check. To require a named test, choose a command that itself fails if the test is missing or skipped. Finish older in-progress Runs using `--verify` with their original version and settings before upgrading.

For Node.js `node --test`, `--verify` also returns `verification_empty` for a complete, uncolored, flat spec or TAP 13 report with zero tests or only skips and passing TODO entries. Individual results must match the totals on a single stream. Additional logs, nested suites and failure diagnostics may prevent recognition. Node.js may report a file as passing when a name filter selects no tests. To require a particular test, have the command check its execution directly.

For pytest, `--verify` returns `verification_empty` when progress and totals agree that every test was skipped or failed as expected. This covers complete, uncolored reports on one stream in common default, `-q` and `-v` formats. The `-qq` option hides the summary, and extra logs can prevent recognition.

To require a passing test body regardless of display format, copy [verify_pytest.py](../../examples/verify_pytest.py) into the project root and run the following in an environment with pytest installed. It runs the suite once, preserves nonzero pytest exit codes and excludes unexpected passes of expected failures (XPASS). To require a specific test, select only that test.

```sh
orchestral --verify 'python3 -B -m verify_pytest -qq' "Fix the failing test"
```

### Python bytecode cache

Sandboxed commands default to `PYTHONDONTWRITEBYTECODE=1` and a fresh `PYTHONPYCACHEPREFIX` per launch. Ordinary Python imports in separate processes can then see equal-size edits with unchanged timestamps, even inside one build script. Explicit compilation still writes to the temporary cache. If a script compiles a module and then changes it, run verification in a separate command. The Host removes these directories with the Run’s temporary storage. An explicit prefix in the Host environment passed to the command overrides both defaults. Explicit bytecode write settings are respected. Interpreters that ignore the environment and approved host execution are outside this protection. Finish pending Runs with the previous version before upgrading.

### Your own OpenAI-compatible server

No YAML or placeholder key is needed for a server without authentication:

```sh
orchestral --base-url http://127.0.0.1:8000/v1
```

A server root, `/v1` base, full `/chat/completions`, or `/responses` endpoint is accepted. If the server
lists exactly one model, Orchestral selects it. Otherwise choose a model explicitly:

```sh
orchestral --base-url http://127.0.0.1:8000/v1 --model your-model-id
```

`OPENAI_BASE_URL` and `OPENAI_MODEL` provide the same shortcut through environment variables.
Explicit command-line values take precedence. An explicit `--backend` or `--profile`
takes precedence over the URL environment variable.

For custom endpoints, model discovery also reads the optional serving capacity
`max_model_len`. The effective context budget is the smaller of this capacity and
the configured Host/backend budgets. Explicit `--model` selection probes the same
metadata with a two-second deadline; if discovery is unavailable, the configured
model remains usable and an undeclared capacity is shown as unknown. For an
endpoint that should not be probed, set backend `config.discover_model_capabilities:
false` and select a model explicitly.

Custom URLs default to **no authentication** and do not inherit your cloud key. For an
authenticated local service or gateway, select its credential environment variable:

```sh
orchestral --base-url https://your-gateway.example/v1 --api-key-env LOCAL_MODEL_API_KEY --model your-model-id
```

Set `LOCAL_MODEL_API_KEY` in your environment first. Orchestral sends it only when explicitly
selected. In YAML, use a provider `endpoint` with `config: { auth: none }` for a keyless service;
the default authentication mode is `api_key`. The model needs tool-calling support to perform
coding actions; OpenAI-compatible HTTP alone does not guarantee a model has that capability.

The official `api.openai.com` service defaults to **Responses API**, including tool calls,
streaming, structured output, images, and stateless continuation of encrypted reasoning.
Other services default to **Chat Completions**. An explicit resource URL selects its protocol;
provider `config.api: responses` or `config.api: chat_completions` overrides the default.
For example, a Responses-compatible gateway can use:

```sh
orchestral --base-url https://your-gateway.example/v1/responses --api-key-env LOCAL_MODEL_API_KEY --model your-model-id
```

Responses sends effort controls as `reasoning.effort`, and output limits as `max_output_tokens`.
It leaves temperature at the service default unless effort is explicitly `none`; this avoids
injecting a sampling parameter into reasoning requests. Optional `sampling.top_p` is passed
through for service validation; other Chat Completions sampling extensions fail locally.
Responses does not accept the compatible-template `on`/`off` thinking switch: select an
effort or `default`. Model support for each effort remains the service's decision.
Tools use non-strict object declarations compatible with the API; the Host still validates
the complete original schema, including mutually exclusive argument forms, before effects.
API choice and schema encoding are bound into recovery identity. Retain the original API
configuration when recovering an unfinished Run created with an earlier protocol.

OpenAI-compatible tool results default to `text`: typed metadata followed by fenced multiline
text in one string. Complete lines in a `file_read` page can carry absolute line numbers
before `|` so the model can cite source locations. Labels appear only in the model input.
Indentation, tabs and line endings after the separator are unchanged. Clipped lines,
inconsistent ranges and pages where labels would be too large retain plain text.
The default text encoding changed in 0.6.0. Finish interrupted Runs with the original
binary before upgrading. A model profile can
explicitly select `config.tool_result_format: json`, `yaml`, or `text_parts`. The last option
requires support for text-part arrays in the server's chat template. These encodings do not
change canonical conversation history. Changing the encoding changes recovery identity for
unfinished Runs; select the previous encoding when recovering one.

Check configuration without starting a task, or query the model list without generating text:

```sh
orchestral doctor
orchestral doctor --base-url http://127.0.0.1:8000/v1 --check-connection
```

`doctor --json` prints a report with credential values omitted. Plain `doctor` does not make
network requests or create configuration files. Reuse the same connection options when
starting a conversation.

### More providers and everyday use

Select another provider explicitly when needed:

```bash
export GOOGLE_API_KEY="..."
orchestral --profile gemini-2.5-flash "Inspect this workspace"
```

From a source checkout, `cargo run --locked -p orchestral-cli -- "Inspect this workspace"`
is equivalent to invoking the installed executable.

The root command is the Agent entry point; there is no `agent` subcommand. Entry mode is
deterministic:

| Invocation | Mode |
| --- | --- |
| `orchestral` with terminal stdin and stdout | Multi-turn TUI |
| `orchestral "fix the bug"` | One-turn Headless |
| `printf 'fix the bug' \| orchestral` | One-turn Headless |

Headless stdout contains only the final Delivery, so it is safe to pipe into another command;
progress and errors use stderr. In the TUI, Enter starts a task or answers the current question.
During a running task, Enter queues an additional message for the next model call without
interrupting generation or dispatched tools. Alt+Enter explicitly interrupts generation to steer.
The pending queue is separate from received conversation input; `/queue` edits or withdraws
messages until the runtime consumes them. If consumption wins an edit race, the draft is
preserved and the edit is rejected. Unconsumed messages from a stopped task remain marked unsent.
Ctrl+J inserts a newline (Shift+Enter also works in supporting terminals). Up/Down edits lines,
then navigates session input history while preserving your draft. Paste supports CJK, combining
characters, and emoji; input over 20 lines shows a bounded preview with Ctrl+P to expand.

F1 or Ctrl+] opens commands without replacing your draft. `/` discovers commands; `//` sends a
literal leading slash. `@` completes workspace paths, with ignored/build directories excluded;
selecting a path does not read its contents. Candidates refresh in the background while the
file menu is open, including newly created and renamed files. `/model`, `/new`, and `/resume` switch configured
models or sessions while idle; session drafts survive switching within the current process.
The `/resume` panel includes “Current session details” for storage and reported usage.
`/context` scopes skill load records to the current or latest request and shows instruction
sources loaded for the process and session compaction records. The footer reports
the latest model request's input tokens, with `≈` for a planning estimate; a provider
usage event replaces the estimate when available. This is neither accumulated
session usage nor live KV-cache occupancy. `limit` is the declared context capacity
intersected with the Host budget; absent metadata remains `unknown`.

`/reasoning` selects reasoning controls for the current model; `/reasoning <value>` and
`--reasoning <value>` set an explicit preference. `default` preserves service defaults.
When a compatible service omits reasoning capabilities, the menu also offers common effort
spellings marked **Unverified**; selecting one asks the service to validate it. These entries
do not claim support. A declared capability list (including an empty list) takes precedence.
Custom efforts remain available through `/reasoning <value>`.
Gemini menus use the adapter's model capabilities without OpenAI-compatible discovery or
Google credential refresh. Gemini 3 and later expose their supported `minimal`, `low`,
`medium`, and `high` levels. Gemini 2.5 offers dynamic thinking with `on`; Flash models
also support `off`, while Pro cannot disable thinking. Unknown models list only `default`;
the service validates explicit native controls.

Google model metadata refreshes in the background. Startup uses cached or bundled
limits without waiting for a download; updates apply when the backend is next
constructed. Requests waiting more than ten seconds show whether the runtime is
waiting for a model response or output. Ctrl+C still interrupts the request.

An empty TUI session opens with the Orchestral logo, the running build's version,
selected model and workspace. Sending the first task opens the conversation view.
Restoring a conversation shows its history instead of the welcome screen.

Adjacent thinking summaries share one folded heading, with their contents hidden by default.
Assistant output and expanded summaries use CommonMark formatting, including nested lists,
task checkboxes, headings, quotes, code, tables, and terminal-width horizontal rules. Math in
`$…$`, `$$…$$`, `\(…\)`, or `\[…\]` is shown as readable Unicode text with scripts, Greek
letters, fractions, and roots. Code stays literal; unsupported, incomplete, or overly complex
formulas remain visible as source. Numeric scripts use Unicode (`x₂`, `x²`); symbolic/text
scripts keep labels at the normal text size (`t_first`, `x^n`), and compound scripts retain parentheses
(`x_(i+1)`). Transcript storage and `/copy` retain the original Markdown.
Ctrl+O expands or collapses tool records and thinking summaries; PgUp/PgDn reads history or the focused panel,
and End follows new output. Native terminal text selection is retained; `/copy` copies the last
committed answer when a local clipboard utility is available. `/`, F1 and `/help` expose the
same action menu, including keyboard shortcuts and appearance settings; `NO_COLOR` disables styling.
While an answer streams, completed Markdown blocks that leave the screen enter native terminal
history immediately. The last block remains editable until more content arrives or the answer commits.
`/skills` searches discovered workspace skills. Enter opens full descriptions and sources; Space
toggles enablement preferences, with pending restart changes distinguished from the current process.
Browsing skills neither loads model instructions nor adds conversation entries.

Esc/Ctrl+C closes the focused panel first, otherwise interrupts an active Run. While idle,
Ctrl+C clears a draft and Ctrl+D exits with empty input; `/quit` stops work and exits. Approvals
require `a`/`d` or an explicit arrow selection before Enter. `replied` means output was delivered;
it does not independently verify the user's goal. Waiting questions accept literal `/` answers;
use F1 to access commands without submitting an answer. Submitted answers and approvals wait
for confirmation before another response is allowed. When a question ends, its previous draft
is restored; edit it or move the cursor before sending so an extra Enter cannot send it accidentally.

The CLI discovers `.orchestral/config.yaml`, `.orchestral/config.yml`,
`configs/orchestral.cli.yaml`, then `orchestral.yaml`. If none exists, the CLI uses embedded
defaults. Each invocation validates the source settings and applies any CLI
overrides in memory. Concurrent terminals can use different connections with
the same read-only configuration file. Older generated files are left untouched.
Use `--config`, `--backend`, `--profile`, or `--model` for
explicit selection. For example:

```bash
orchestral --backend deepseek --model deepseek-chat "inspect this crate"
orchestral --backend google --model gemini-2.5-flash "inspect this crate"
```

OpenAI-compatible providers use their configured key environment variable. Google supports
`GOOGLE_API_KEY` for the Gemini API and the standard Application Default Credentials chain for
Vertex AI: `GOOGLE_APPLICATION_CREDENTIALS`, the file created by
`gcloud auth application-default login` (`~/.config/gcloud/application_default_credentials.json`
on Unix), or an attached Google Cloud service account. `--credential-file PATH` is a convenience
override for a service-account JSON key; a Vertex project must resolve from the credential or
`GOOGLE_CLOUD_PROJECT`.

For dynamic Google credentials, an HTTP 401 triggers a credential-cache reset and one retry
with a newly acquired token. This lets long-running sessions recover from rejected cached
tokens, including after system suspend. Refresh is cancellable and uses the response-header
timeout. A second 401, a 403, or a static API key/bearer token remains an authentication error;
an accepted response stream is never replayed by this recovery path.

`--session-id` gives multiple turns a stable durable Session identity; `--no-mcp` and
`--no-skills` disable those planes.

Find and resume built-in Agent conversations:

```bash
orchestral sessions list                         # Current workspace, most recent first
orchestral sessions list --search parser         # Search titles or Session IDs
orchestral sessions list --all --limit 20 --json  # All workspaces, including legacy sessions
orchestral sessions show SESSION_ID              # Original conversation and Tool results
orchestral resume SESSION_ID                     # Restore history in the interactive terminal
orchestral resume --last                         # Most recent session in this workspace
orchestral resume --last "Continue verification"  # Headless follow-up; stdin pipes also work
```

`sessions list/show` default to the built-in Agent; select external Codex history
with `--connector codex`. Lists support `--cursor` pagination. Browsing needs no
model credentials and starts no model, Tool, or recovery execution. Discovery is
rebuilt from Run/Session journals. Context compaction does not replace the original
TUI transcript; Tool results have bounded display excerpts, with full records
available through `sessions show SESSION_ID --json`.

New Runs record workspace and model provenance. `--last` selects only the current
workspace; resuming another workspace by ID reports the required `-C`. Provenance
never grants Tool permissions. Legacy sessions without metadata remain available
through `--all` and explicit IDs, and are excluded from automatic `--last` selection.
After a completed conversation, new input creates a new Run. Unfinished Runs first
use the Controller's existing checkpoint recovery contract: pending input and
approval remain interactive, unobserved model attempts become `Incomplete`, and
committed Tool effects are not repeated. Uncertain effects remain `UnknownEffect`;
incompatible recovery identities fail explicitly. Each filesystem journal permits
one Host writer. Local CLI sessions use separate directories under
`journal.root_dir/sessions`, so multiple terminals can work in the same project.
The same session can only be controlled by one terminal at a time. Browsing and
resume include both these sessions and legacy journals; `serve` keeps its shared
Host journal and writer lease.

Long conversations retain their original records through repeated compaction.
The compactor follows journal references back to original exchanges, avoiding
repeated summarization of lossy summaries. A follow-up can restore the most
recent compacted user request verbatim within the history/token budget. Bounded
summaries retain typed failure outcomes; successful Tool execution alone is not
evidence that the task has been verified.

The built-in `session_read` Tool lets the Agent search a readable view of its original
Session history, then read exact JSON fields or paginated chunks. Provider continuation,
private Tool-call extensions and inline image bytes are excluded; journal records remain
unchanged. It cannot select another
Session, and uses the same Host grants, cancellation and effect journal as other
Tools. See [Session Context and Recall](../../docs/agent-foundation/session-context-v1.md)
for snapshot cursors, SDK registration and recovery compatibility.

The built-in Agent reuses existing project instructions. For `-C` and each
`--add-dir`, it discovers documents along the path from the nearest Git root to
the selected directory. Git worktree `.git` files are supported; outside Git,
only the selected directory is checked. Each directory contributes its first
nonempty file in this order: `AGENTS.override.md`, `AGENTS.md`, `CLAUDE.md`.
Ancestor instructions precede more specific ones; shared sources are deduplicated
across overlapping workspaces. Every document retains its source and directory
scope. Unrelated descendants and other agents' global profiles are not imported
automatically; select additional directories with `--add-dir`.

For each command the built-in Agent starts, an omitted `workdir` selects the
primary workspace. Relative directories resolve from that same root. Use the
absolute path to run in an additional workspace. A previous command's working
directory does not change the default.

Instructions are a Host-startup snapshot, retained through compaction and model
retries. Restart the Host to reload changes. Recovery rejects an old Run if its
instruction snapshot has changed. Instructions cannot grant tool permissions.
Same-directory aliases such as `AGENTS.md -> CLAUDE.md` work; escaping symlinks,
invalid UTF-8, and oversized documents produce explicit errors rather than
silently dropping project rules.

Transient model failures before any text, tool call, or Finish automatically retry within
the current model step, with exponential backoff and at most three retries by
default. CLI/TUI progress shows the wait, which cancellation and Steer can
interrupt. A request that only reported usage can retry; its latest usage snapshot
is retained in checkpoints and added once to the Run's reported usage. Requests
that already produced text, tool calls, or Finish are not automatically reissued;
model retries never repeat previously executed tools.
With explicit cumulative Run token/cost limits, only rate-limit rejections without
usage retry, since failed requests may have consumed more than their last reported usage.
Uncertain model attempts after process loss retain the existing recovery contract.

An explicit context-capacity rejection before any usage or generated content has a
separate recovery policy. By default the agent retries once, targeting half the
rejected input's planning size while compacting complete exchanges and retaining
task and permission facts. If required context cannot fit that preferred target,
compaction can use a ceiling still strictly below the rejected planning size and
bounded by cumulative Run limits. The new request consumes a model step; completed tools are not
repeated. An irreducible context or a second rejection ends the run explicitly.
The OpenAI-compatible adapter requires HTTP 400 with `error.code` equal to
`context_length_exceeded`; ordinary parameter errors and errors after generation
do not trigger this recovery. The rejection and smaller budget survive restart.
Successful generation resets the consecutive retry count while the smaller input
ceiling remains in force for later tool rounds in the same Run. When compacting
paged tool results, summaries prioritize an intact reference and continuation
cursor; original content remains available through Session recall.

Configure discovery, compatibility filenames, and retries as follows:

```yaml
agent:
  project_instructions:
    enabled: true
    max_bytes: 65536
    fallback_filenames: [CLAUDE.md, TEAM_GUIDE.md]
  model_retry:
    max_retries: 3 # 0 disables automatic retries
    base_delay_ms: 500
    max_delay_ms: 8000
  context_recovery:
    max_retries: 1 # 0 disables context-capacity recovery
```

Credential-free CLI/PTY E2E tests cover instruction precedence, scope, snapshots,
retries, cancellation, Steer, and preservation of tool effects:

```bash
cargo test -p orchestral-cli --test agent_live_e2e
```

The opt-in live coding test checks both existing instruction filenames using
Vertex credentials and spends real model quota:

```bash
cargo test -p orchestral-cli --test agent_live_e2e live_agent_uses_existing_project_instructions_for_coding -- --ignored --test-threads=1
```


## Tools and permissions

Minimal coding task:

```bash
orchestral "Repair the failing project in this workspace, run its tests, and report the verified result."
```

The built-in file tools include `file_read`, bounded path lookup with `file_search`, and content
lookup with `text_search`. If a `file_read` page contains CRLF, the agent receives an edit
hint alongside the original text. Other pages can have different line endings.
For changes, `file_edit` requires a unique match including the exact line endings.
Batch known changes to one file with `edits: [{old_text, new_text}, ...]`; every match
is resolved against the original file, overlapping matches are rejected, and all
changes commit together. The single `old_text`/`new_text` form remains supported;
do not combine it with `edits` in one call.
`apply_patch` handles structured Add/Update/Delete changes. Updates treat LF and CRLF
as equivalent line boundaries and still match spaces and indentation exactly. Add context
if multiple matches differ only in line endings. Updates preserve local line endings and
the final newline state. Finish interrupted runs with the original version before upgrading
because changes to tool results or patch matching can prevent resuming them with the new version.
`file_write` creates or replaces a
complete file with the applicable version preconditions. Workspace selectors refer to workspaces
supplied by the Host. File tools, `exec_command` / `write_stdin`, Artifact/Session reads, and MCP
calls all remain behind Host policy and effect journaling.

On macOS and Linux, `exec_command` launches one Host-resolved shell and may run ordinary child
programs and local toolchains inside the OS sandbox; it does not require a per-program allowlist. The actual boundary
is the Host-approved read/write roots, exact network targets, captured environment, time/output
limits, exact approval, and effect journal. Ambient environment is not inherited wholesale and
network access is disabled by default. MCP stdio launch identities remain explicitly configured by
the Host. Model-visible arguments cannot expand any of these permissions.

Native Windows commands run with the current user's OS permissions after exact Host approval;
they have process supervision and output/time limits, but no filesystem or network isolation.

`tools.exec.pipeline_exit_status` defaults to `auto`: Bash and Zsh commands enable `pipefail`,
so a pipeline returns the rightmost nonzero stage status even if its final output filter succeeds.
Other shells, including POSIX `sh`/dash, fish, PowerShell, and cmd, retain native behavior.
Select `pipefail` to require Bash/Zsh (unsupported shells fail configuration), or `native` to
preserve the shell's original options. The CLI tool description reports the effective behavior;
SDK Hosts can set the same policy with `GuardedExecCommandExecutor::with_pipeline_exit_status`.
This does not enable `errexit`: explicit recovery (`|| true`), later successful commands, or a
nested shell can still mask failures. Consumers that stop reading early can cause producer
SIGPIPE and a nonzero pipeline status. Prefer the tool's output limit when shortening validation
output, and check the validation command's own status when intentionally handling these cases.

Command temporary files live outside the workspace in a private Host-managed directory.
`TMPDIR`, `TMP`, and `TEMP` point to one Run-specific child: commands in the same Run share it,
and the sandbox cannot access another Run's child. The directory stays alive while processes
use it and is reclaimed when the Run ends. The CLI keeps the Host root identity stable across
restarts; existing Run directories from another Host or a crash are never silently reused.
SDK Hosts must include `ProcessSupervisor::runtime_temp_root()` in the Host/Run/exec Tool
filesystem read/write grants. File Tools retain their workspace-only restrictions.

Use `exec_command` with just `cmd` for foreground work. Standard input is closed.
Pipelines and redirections still work. The default foreground wait ends on exit,
after 60 seconds without stdout or stderr, or after 120 seconds in total.
Host limits and yield requests can end the wait earlier. If the command is
still running, the result includes its session ID.
Workdir, permissions and output limits remain separate options.

| Intent | Optional launch argument | Default wait |
|---|---|---|
| Background with stdin closed | `"session":{"kind":"background"}` | 1 second or exit |
| Interactive terminal | `"session":{"kind":"tty"}` | Up to 10 seconds or a pause in output |
| Pipe for later input | `"session":{"kind":"pipe"}` | Up to 10 seconds or a pause in output |

Use `return_after_ms` inside `session` to set a custom observation window.
Use `write_stdin` to send input or poll. Empty non-TTY polls wait for exit for up to 60 seconds.
TTY polls and writes wait up to 5 seconds for an output pause. For these follow-up calls
use `wait_mode` to choose `completion` or `output` and `yield_time_ms` to set the window.
Host limits can shorten either wait. Steer input can return control early without stopping
or replaying the process.

For a `pipe` session, set `close_stdin` to `true` on the final `write_stdin`
call when the program reads until EOF. Include any final text in `chars`.
The call closes only the input stream and waits for exit by default. If the
session remains alive, poll for more output. An empty poll leaves input open.
Closing input is irreversible and is unavailable for a TTY.

In output mode, a result without exit status includes `output_wait_ms`, the elapsed milliseconds
for this observation. A pause in output can end even a long wait early. To check the exit code,
poll the same session with `write_stdin`, set `wait_mode: "completion"` and omit `chars`.

### Overlapping independent slow checks

The Generic Agent normally runs commands in the foreground. When several slow checks are
independent and safe to run together, the default instructions ask the model to launch them in
one response. Each `exec_command` call uses the following option.

```json
{"session":{"kind":"background","return_after_ms":1}}
```

The 1 ms limit applies to the first wait. Once the tool returns, the next launch can start while
the previous process continues. The model can collect exit codes with a batch of `write_stdin`
calls and keep waiting only for sessions that are still running. Sessions belong to one Run.
The Host closes any remaining processes when that Run ends.

An extra model round trip can outweigh the savings on short commands. Run commands that share
writable state or depend on each other in sequence. Confirm exit code 0 before taking a step that
requires the previous one to succeed. With `--verify`, wait for all checks to finish, then run the
required command separately in the foreground. Host permissions, approvals and default waits stay
the same. Actual overlap depends on the calls the model chooses.

### Output allowance and execution order

The CLI, TUI, and `serve` share the `tools.max_inline_output_bytes` setting. A larger byte allowance
can reduce Artifact paging while using more model context. It applies to each result; the entire
request still has to fit the model's context window. Command capture limits remain separately
controlled by `tools.max_output_bytes`.

With no explicit inline limit, ordinary results use up to 32 KiB. When the known context
window has at least 65,536 tokens left after the output reserve, a file read from line one
with an explicit line count or an explicitly sized artifact page can return up to 64 KiB
inline, including escaping and metadata.

Merge these optional fields into an existing connection configuration. `agent.system_prompt`
adds Host instructions to the Agent contract. If you already use that field, combine the desired
wording with your existing instructions. Host policy continues to govern all execution.

```yaml
tools:
  max_inline_output_bytes: 8192
agent:
  system_prompt: >-
    Preserve the user's requested action order. When an inspection or validation is
    requested before a change, execute it and observe its result before any tool
    changes the target. If that check's command and working directory are already
    known, batch it with independent read-only inspections instead of delaying it
    for unrelated metadata reads. A check after the change cannot establish the
    initial state. Before finishing, verify which requested steps actually ran and
    report any omissions.
```

This configures the output allowance and guidance; inspect the actual tool trace and final checks
to assess whether a task followed the requested order. Increasing the allowance or adding
instructions alone does not establish a performance or completion guarantee.

### Skills and MCP

With `skills.auto_discover: true`, the CLI discovers `SKILL.md` packages under workspace
`.claude/skills`, `.codex/skills`, and `skills`, plus any explicit `skills.directories`. Only Skill
descriptors enter initial Context; `skill_read` loads the selected instructions, and relative
resources resolve from that Skill's directory. MCP stays separate: `mcp.servers` accepts
Host-configured stdio or Streamable HTTP transports, and discovered MCP methods become guarded,
namespaced Tools rather than prompt text.

Local MCP servers use the same Host registry as remote servers. An explicit `.mcp.json` can be
loaded with `orchestral --mcp-config PATH`; it is never auto-executed merely because a repository
contains one. Orchestral resolves the exact executable, gives it an isolated private HOME, and
limits its cwd, read/write roots, environment, and network independently from generic shell Tools.
Registered launchers may form a process tree by default (for `npx`, `uvx`, or shell wrappers), but
every descendant remains inside that MCP server's sandbox; set `allowChildProcesses: false` for a
single-process server.
The same manifest can be pinned in the main config with `mcp.import_files`:

```yaml
mcp:
  import_files: [.mcp.json]
```

```json
{
  "mcpServers": {
    "local": {
      "type": "stdio",
      "command": "/absolute/path/to/server",
      "args": [],
      "allowChildProcesses": true,
      "cwd": ".",
      "readableRoots": ["/absolute/path/to/server-bundle"],
      "networkTargets": ["localhost:4317"]
    }
  }
}
```
