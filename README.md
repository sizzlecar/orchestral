<p align="center"><img src="assets/brand/logo-mark.svg" alt="Orchestral" width="80"></p>

# Orchestral

**A runtime for reliable, interactive AI agents.**

Agents are the new processes. Orchestral is the runtime.

[Website](https://orch.pandaailabs.com) · [中文](README.zh-CN.md)

## See it in action

One local model. Three Orchestral terminals inspecting code, fixing bugs, and
running tests concurrently.

[![Watch the Ferrum + Orchestral demo](https://ferrum-downloads.pandaailabs.com/v0.3.1/ferrum-orch-three-agents.png)](https://ferrum-downloads.pandaailabs.com/v0.3.1/ferrum-orch-three-agents.mp4)

[Watch the English demo](https://ferrum-downloads.pandaailabs.com/v0.3.1/ferrum-orch-three-agents.mp4) · 50 seconds · 8× speed.

<details>
<summary><strong>Try it locally</strong></summary>

Ferrum is an optional local model server for this example, not an Orchestral
dependency. Orchestral also connects to other OpenAI-compatible providers.

**Upgrading to 0.6.0**

Finish pending tasks with the original executable and configuration. Keep a backup of the workspace and session data. The official 0.5.0 CLI cannot resume built-in Agent sessions after 0.6.0 writes to them. If you switch back, use a new session or one untouched by 0.6.0. Reopen newer sessions with 0.6.0.

On macOS (Apple Silicon) or Linux (x86_64), install the latest releases:

```sh
curl -fsSL https://ferrum.pandaailabs.com/install.sh | sh
curl -fsSL https://orch.pandaailabs.com/install.sh | sh
```

On Windows (x86_64), use PowerShell:

```powershell
irm https://ferrum.pandaailabs.com/install.ps1 | iex
irm https://orch.pandaailabs.com/install.ps1 | iex
```

Open a new terminal after installation, then start Ferrum:

```sh
ferrum serve --model unsloth/Qwen3.5-9B-GGUF
```

Ferrum automatically selects an available backend and downloads the model and
metadata as needed, reusing its cache on later starts. Wait for the server to be
ready, then open another terminal in your project directory and run:

```sh
orchestral --base-url http://127.0.0.1:8000/v1
```

Type a task and press Enter. These defaults are a quick starting point, not a
reproduction of the recording's three-session configuration or performance.

</details>

<details>
<summary><strong>Advanced: reproduce the recording configuration</strong></summary>

The recording uses an **M1 Max Mac with 32 GB unified memory**, Metal, and
**Qwen3.5-9B Q4_K_M**. The commands below reproduce its serving settings:
24,576 tokens per context, three active sequences, a 20 GiB runtime memory budget,
and the model's default thinking behavior. Use **Ferrum 0.10.0** and
**Orchestral 0.3.1**. No JSON configuration or API key is required.

Install both programs once, then open four terminal panes:

```sh
curl -fsSL https://ferrum.pandaailabs.com/install.sh | sh -s -- --version 0.10.0 --backend metal
curl -fsSL https://orch.pandaailabs.com/install.sh | sh -s -- --version 0.3.1
export PATH="$HOME/.local/bin:$PATH"
ferrum --version
orchestral --version
```

**Terminal 1 — upper left: start Ferrum.** The first start downloads the selected
GGUF and its model/tokenizer metadata from Hugging Face; subsequent starts reuse
the cache. The repository revision and filename select the weights used in the video.

```sh
ferrum serve \
  --model unsloth/Qwen3.5-9B-GGUF@3885219b6810b007914f3a7950a8d1b469d598a5 \
  --gguf-file Qwen3.5-9B-Q4_K_M.gguf \
  --served-model-name Qwen3.5-9B \
  --backend metal \
  --numerical-profile qwen3_5.f32-master \
  --host 127.0.0.1 --port 8001 \
  --max-model-len 24576 \
  --max-num-seqs 3 \
  --max-num-batched-tokens 3072 \
  --scheduler-prefill-step-chunk 1024 \
  --scheduler-active-decode-prefill-chunk 256 \
  --enable-prefix-cache \
  --runtime-memory-budget-bytes 21474836480 \
  --prefix-rendezvous-max-wait-ms 180000
```

Leave Ferrum running. In another terminal, check that it is ready before starting
the agents. This discovers the served model without generating a response:

```sh
orchestral doctor --base-url http://127.0.0.1:8001/v1 --check-connection
```

**Terminal 2 — upper right:** replace the path with your first project directory.

```sh
cd /path/to/project-a
orchestral --base-url http://127.0.0.1:8001/v1
```

**Terminal 3 — lower left:** open your second project.

```sh
cd /path/to/project-b
orchestral --base-url http://127.0.0.1:8001/v1
```

**Terminal 4 — lower right:** open your third project.

```sh
cd /path/to/project-c
orchestral --base-url http://127.0.0.1:8001/v1
```

Type a task in each Orchestral terminal and press Enter. Each session uses the
same Ferrum server. The video uses three separate Rust projects with Cargo
installed, and asks each agent to fix failing tests, preserve the public API,
run `cargo test`, and explain the fix in English.

</details>

## What it does

- Read code, edit files, and run commands.
- Answer questions, approve actions, steer, or cancel as it works.
- Resume recorded conversations and unfinished work.
- Use it in your terminal, control it from a browser, or embed it in Rust.

## Install

Install the latest release on macOS or Linux:

```sh
curl -fsSL https://orch.pandaailabs.com/install.sh | sh
```

Open a new terminal after installation. Homebrew is also available:

```sh
brew install sizzlecar/orchestral/orchestral
```

On Windows, use PowerShell:

```powershell
irm https://orch.pandaailabs.com/install.ps1 | iex
```

See [Releases](https://github.com/sizzlecar/orchestral/releases) for downloadable
archives, or build from source:

```sh
git clone https://github.com/sizzlecar/orchestral.git
cd orchestral
cargo install --locked --path apps/orchestral-cli
```

## Start

In your project directory:

```sh
export OPENAI_API_KEY="your-api-key"
orchestral
```

Or run a task directly:

```sh
orchestral "Find the bug, fix it, and run the relevant tests."
orchestral resume --last
```

If sessions share the latest update time, use `orchestral sessions list` and choose one with `orchestral resume <SESSION>`.

For everyday tasks, describe the change and the tests you want. If a test command failed, no tests ran, or the code changed after a test started, the built-in Agent may ask the same model to check its reply once for unsupported claims. This uses the current budget and never runs tests. If the review fails, the CLI saves a draft and exits with a nonzero status. See [default test checks](docs/guide/usage.md#default-test-checks).

Sandboxed commands use a separate Python bytecode cache per launch and suppress automatic writes by default. On Unix, a direct Python command may reuse the installed cache for top-level standard library modules through a temporary link. Only runtime directories already readable outside the workspace qualify. Commands that explicitly compile a module and then regenerate it should recheck it in a separate launch. Finish interrupted runs with the original binary before upgrading.

The local CLI creates per-directory Git ignore rules for generated files in `.orchestral/agent-journal` and `.orchestral/artifacts`. Existing ignore files are left alone. Review your own rules and any already tracked history before committing. Ignore rules do not protect files that Git already tracks.

Run `orchestral doctor` to inspect the active configuration and available profiles. Start with `orchestral --profile deepseek-chat` for a one-off selection, or use `/model` within a conversation. See the [usage guide](docs/guide/usage.md).

For unattended runs, use `--input-mode none`. Headless execution denies operations needing new approval. The default `auto` accepts replies only from a terminal. To answer questions or approvals through a trusted pipe, pass the prompt as an argument and explicitly set `--input-mode interactive`.

If the Host denies an approval request, the Generic Agent skips the rest of that tool batch. For the rest of the Run it can inspect data using dedicated read-only tools and report the limitation. A new Run in the same session uses the normal Host policy again.

Local Agent commands inherit supported values of `CARGO_INCREMENTAL`, `CARGO_PROFILE_DEV_DEBUG`, and `CARGO_PROFILE_TEST_DEBUG` so Cargo can reuse compatible builds from your terminal. Start Orchestral from the same environment.

When the built-in Agent runs a direct test command such as `npm test`, `npm run test`, `pnpm test`, `yarn test` or `bun test`, a failure can trigger a review before it delivers an answer. Editing files with built-in tools after a successful check can also trigger review. This uses at most one additional model request per turn. Arbitrary scripts and shell pipelines can fall outside this check. A zero exit code alone cannot confirm which tests ran.

<details>
<summary>Optional · Require a specific check in a script</summary>

When a script must stop unless a particular check passes, use the local built-in Agent's `--verify` option. This example requires the tests for one Rust package.

```sh
orchestral --verify 'cargo test -p my_crate' "Fix the failing test"
```

The Agent uses the existing tools and approvals. The Agent must start the exact command in the primary workspace after the last potentially mutating action in this Run, with TTY and interactive stdin disabled. It must then observe exit code 0. A missing, pending, failed or stale check leaves a partial reply in the journal and a nonzero exit status in one-shot mode. The CLI never dispatches an extra command automatically. Keep secrets out of the command as it is sent to the model and logged. Repeat the same flag when resuming an unfinished Run.

If the model answers before the Host can confirm the required check, the session journal keeps the draft and the verification issue together. Future model requests and summary inputs use the Host issue in place of that draft. The TUI labels the partial answer as unverified. This applies to new records only. Earlier binaries cannot read the new `run_output_unverified` record. Back up sessions before upgrading and restore that backup if you need to roll back.

A complete report without a confirmed passing test can also leave the Run incomplete with `verification_empty`. This covers empty or entirely ignored standard Rust suites and Python `unittest` reports with zero tests or matching progress showing only skips and expected failures. A test marked as an expected failure does not count as a passing test. In quiet mode the count of expected failures must match the number of tests run, with no skips. When both setup and test methods are skipped, use verbose mode (`-v`) with a runner that prints the full names of both. Compact output alone cannot distinguish these skips from skipped subtests. Python 3.9 can report a mix of passed and skipped subtests as a skipped method. If this leaves the Run incomplete, put the required check in a separate test method. A quiet skip count by itself is ambiguous. A partial log, an unfamiliar format, or more than 1 MiB of combined output falls back to exit status. To require a specific case, make your command fail if that case is missing or skipped. Finish interrupted runs with the binary that started them before upgrading. This also applies to runs without `--verify` because command output now tracks earlier stderr.

For Node.js `node --test`, `--verify` also returns `verification_empty` for a complete, uncolored, flat spec or TAP 13 report with zero tests or only skips and passing TODO entries. If several reports run back to back on one stream, each must be complete and its individual results must match its totals. A passing test in any report rules out this warning. Additional logs, nested suites and failure diagnostics may prevent recognition. Node.js may report a file as passing when a name filter selects no tests. To require a particular test, have the command check its execution directly.

For pytest, `--verify` returns `verification_empty` when progress and totals agree that every test was skipped or failed as expected. This covers complete, uncolored reports on one stream in common default, `-q` and `-v` formats. For direct `pytest` and `python -m pytest` commands, Orchestral also checks complete `-qq` progress percentages and `-q -s` progress followed by matching totals on stdout. Script wrappers, custom options, interleaved logs and incomplete output can prevent recognition.

To require a passing test body regardless of display format, copy [verify_pytest.py](examples/verify_pytest.py) into the project root and run the following in an environment with pytest installed. It runs the suite once, preserves nonzero pytest exit codes and excludes unexpected passes of expected failures (XPASS). To require a specific test, select only that test.

```sh
orchestral --verify 'python3 -B -m verify_pytest -qq' "Fix the failing test"
```

For Python suites that use subtests, copy [verify_unittest.py](examples/verify_unittest.py) from the release archive or source tree to your project root and run the following from that directory.

```bash
orchestral --verify 'python3 -B -m verify_unittest discover' "Fix the failing test"
```

This optional standard-library runner requires a successful suite and at least one passing test or subtest. A later failure still fails verification. It cannot establish that a particular test ran. Review project code before running tests.

</details>

If the TUI shows `unknown`, Run continuity needs reconciliation. Your draft is
preserved; use `/resume` to reattach, or Ctrl+C / `/quit` to exit. A lost connection
or journal write failure is not treated as successful completion.

Use `orchestral serve --pair` for browser access.
On phones, the PWA shows one conversation. Tap the shortcut below the composer to
return to the previous or pinned conversation. **全部** lists sessions across
Codex, Claude Code and Orch. Each session keeps its own draft. **···** opens
model settings and session controls. Wide screens retain the two-pane workspace.
Use `?layout=split` or `?layout=focus` to override the layout at startup.
The PWA discovers running Orchestral TUIs under the same user, plus local Codex and Claude Code sessions.
Orchestral terminals and the PWA share one session, approval broker, and running task;
both can send messages, resolve approvals, and cancel. Use the same user configuration
directory for `serve` and the terminal (including `ORCHESTRAL_HOME`, if set).
Terminals started before upgrading must be reopened with the new binary using
`orchestral resume --last` to publish their local control endpoint. Closing the
terminal does not cause the gateway to start a replacement process.

Host-owned Claude sessions support user input, streaming turns, approvals and cancellation. Existing Claude
terminals can receive PWA messages and expose history and, with
`orchestral serve --claude-approvals`, tool approvals. Messages sent to an existing
terminal retain native peer origin; Claude adds its cross-session explanation.
They do not confer user approval. See the
[Claude Code connector](plugins/orchestral-agent-claude/README.md) for setup and
the supported control boundaries.

## Configure

Connect models, MCP tools, and skills through the [configuration](configs/orchestral.cli.yaml).
For Rust integration, use the [SDK](core/orchestral). Run `orchestral --help` for commands.

### Discover project documentation

At startup the built-in Agent checks the primary workspace root for nonempty regular files named `README.md`, `README.rst`, `README.adoc`, `README`, `API.md`, `ARCHITECTURE.md`, `CONTRIBUTING.md` and `DEVELOPMENT.md`. It sends only matching names to the model. This check skips symlinks and never reads document contents. The model can request relevant files through the normal tools and permissions. An available name does not establish that the Agent has read or tested anything.

The Host records the list with each new Run. Restart the Host to refresh it. Setting `agent.project_instructions.enabled` to `false` disables this check along with automatic instruction discovery. Specifying any `agent.project_references` also skips this filename check.

### Supply project references

When a fix depends on project conventions, list the relevant files in a configuration dedicated to that project. The list defaults to empty.

```yaml
agent:
  project_references:
    - docs/api.md
    - docs/units.txt
```

The Host reads these paths relative to the primary workspace at startup. Files must contain nonempty UTF-8 text and fit within 16 KiB in total. Missing files, symbolic links and oversized inputs stop loading. Restart the Host to refresh the snapshot. Recovering an unfinished run requires the original snapshot.

Each Generic Agent request sends the reference text to the model as user data and counts it against the input budget. Project instructions and tool permissions remain separate. Exclude secrets and material you cannot share. Keep repository-specific paths out of shared configurations.
