<p align="center"><img src="https://raw.githubusercontent.com/sizzlecar/orchestral/main/assets/brand/logo-mark.svg" alt="" width="72"></p>

# Orchestral

**Start a coding task in your terminal. Follow it from your phone.**

Orchestral reads your code, edits files and runs tests in your workspace. Use a local model or a cloud API. Review changes, approve commands and steer the agent as it works.

[Website](https://orch.pandaailabs.com) · [50-second demo](https://ferrum-downloads.pandaailabs.com/v0.3.1/ferrum-orch-three-agents.mp4) · [中文](https://github.com/sizzlecar/orchestral/blob/main/README.zh-CN.md)

## Install

**Upgrading to 0.6.0?** Finish pending tasks with the old binary and configuration. Back up your workspace and sessions. Version 0.5.0 cannot resume built-in agent sessions updated by 0.6.0.

**macOS and Linux**

```sh
curl -fsSL https://orch.pandaailabs.com/install.sh | sh
```

**Windows PowerShell**

```powershell
irm https://orch.pandaailabs.com/install.ps1 | iex
```

Homebrew · `brew install sizzlecar/orchestral/orchestral` · [Download binaries](https://github.com/sizzlecar/orchestral/releases/latest)

**Cargo from the 0.6.0 source tag**

```sh
cargo install --locked --git https://github.com/sizzlecar/orchestral --tag v0.6.0 orchestral-cli
```

## Start

Open a new terminal in your project. With `OPENAI_API_KEY` set, run a task directly or enter `orchestral` for an interactive session.

```sh
orchestral "Reproduce the failing test, fix the bug and rerun the test."
```

For a local OpenAI-compatible server such as Ferrum, use its endpoint instead.

```sh
orchestral --base-url http://127.0.0.1:8000/v1
```

| To | Run |
| --- | --- |
| Resume your latest conversation | `orchestral resume --last` |
| Check settings and model profiles | `orchestral doctor` |
| Switch models during a conversation | `/model` |

## Mobile control (PWA)

Run `orchestral serve --pair` to open the web interface locally. For your phone, [configure HTTPS and pair the device](https://github.com/sizzlecar/orchestral/blob/main/docs/guide/web.md). Switch between Orchestral, Codex and Claude Code sessions. Each conversation keeps its own draft.

## What's new in 0.6.0

Long commands need fewer status checks. Conversations retain recent exit codes across context compression. On phones, switch back to the previous session with one tap.

Check test counts and exit codes before relying on a reply. For unattended tasks, you can [require a specific check](https://github.com/sizzlecar/orchestral/blob/main/docs/guide/usage.md#optional-checks-for-scripts).

[User guide](https://github.com/sizzlecar/orchestral/blob/main/docs/guide/usage.md) · [Configuration](https://github.com/sizzlecar/orchestral/blob/main/configs/orchestral.cli.yaml) · [Rust SDK](https://docs.rs/orchestral) · [Release notes](https://github.com/sizzlecar/orchestral/releases/tag/v0.6.0)
