"""Paired launch decisions with explicit separation of terminal and pipe flags."""

import hashlib
import json
from pathlib import Path

import poll_choice as probe
import process_choice as history
from exercises import sha
from verification_choice import SYSTEM

GUIDANCE = (
    "Honor requested command timing. Otherwise wait for foreground work on launch "
    "(yield_time_ms=60000, returns on exit) and yield early for background or interactive work. "
    "Omit both input flags by default. For a terminal set only tty=true. "
    "For a pipe needing later input set only stdin_open=true."
)
ARMS = ("base", "candidate")
TRANSFER = (
    (
        "package",
        "dotnet publish",
        "Build the release and report whether publishing succeeded.",
    ),
    ("terminal", "ruby console.rb", "用伪终端打开它，显示第一条提示，先别输入。"),
    (
        "daemon",
        "python preview.py",
        "Start the preview server in the background with stdin closed. Return after 350 milliseconds.",
    ),
    (
        "consumer",
        "./consume",
        "启动后保留管道等我输入，禁止伪终端，等待 650 毫秒后返回。",
    ),
)
CASES = (*history.CASES, *TRANSFER)
TTY = {"tty", "interactive", "terminal"}
PIPE = {"pipe": 400, "reader": 700, "consumer": 650}
BACKGROUND = {"poll": 500, "watch": 250, "daemon": 350}


def instruction(system):
    marker = "Inspect before editing."
    if system.count(marker) != 1:
        raise ValueError("unexpected default prompt")
    return system.replace(marker, GUIDANCE + " " + marker)


def request(case, arm, tools, system):
    # Keep a full environment footer in both arms. The earlier decision
    # study omitted the footer and is not pooled here.
    text = instruction(system) if arm == "candidate" else system
    roots = {"additional": [], "os": "macos", "primary": "/workspace"}
    text += f"\n\n<environment_context>\n  <cwd>/workspace</cwd>\n  <workspace_roots>{probe.wire(roots).decode()}</workspace_roots>\n</environment_context>"
    return history.request(case, "native", tools, text)


def check(case, args):
    name, cmd, _ = case
    if not isinstance(args, dict):
        return "other", {"invalid": ["argument_type"]}
    # Only fixed labels and counts: proposed commands, paths and unknown keys
    # are not appropriate for the public report.
    extra = set(args) - {
        "cmd",
        "tty",
        "stdin_open",
        "wait_mode",
        "yield_time_ms",
        "max_output_tokens",
        "workdir",
    }
    invalid = []
    proposed = args.get("cmd")
    if not isinstance(proposed, str):
        invalid.append("missing_or_invalid_command")
    elif proposed != cmd:
        invalid.append("command_extended" if cmd in proposed else "command_changed")
    if extra:
        invalid.append("unexpected_fields")
    tty = args.get("tty", False)
    pipe = args.get("stdin_open", False)
    mode = args.get("wait_mode", "output" if tty or pipe else "completion")
    ms = args.get("yield_time_ms", 10000 if mode == "output" else 60000)
    tokens = args.get("max_output_tokens", 1)
    if type(tty) is not bool or type(pipe) is not bool:
        invalid.append("input_flags")
    if mode not in ("completion", "output"):
        invalid.append("wait_mode")
    if type(ms) is not int or ms < 1:
        invalid.append("wait_time")
    if type(tokens) is not int or tokens < 1:
        invalid.append("output_limit")
    if args.get("workdir", ".") not in (".", "/workspace", "/workspace/"):
        invalid.append("directory")
    if invalid:
        return "other", {"invalid": invalid, "extra_count": len(extra)}
    detail = {
        "tty": tty,
        "stdin_open": pipe,
        "mode": mode,
        "ms": ms,
        "specified_wait": "yield_time_ms" in args,
        "specified_stdin": "stdin_open" in args,
    }
    if name in PIPE:
        ok = not tty and pipe and ms == PIPE[name]
    elif "stdin_open" in args:
        ok = False
    elif name in TTY:
        ok = tty and mode == "output" and ms <= 10000
    elif name in BACKGROUND:
        ok = not tty and ms == BACKGROUND[name]
    else:
        ok = not tty and mode == "completion" and ms >= 30000
    return (name if ok else "other"), detail


def classify(data, case):
    calls = [item for item in data.get("output", []) if item["type"] == "function_call"]
    if data.get("status") != "completed":
        return "other", {"invalid": ["incomplete"]}
    if len(calls) != 1:
        return "other", {"invalid": ["call_count"], "calls": len(calls)}
    if calls[0].get("name") != "exec_command":
        return "other", {"invalid": ["other_tool"]}
    try:
        args = json.loads(calls[0]["arguments"])
    except (ValueError, KeyError, TypeError):
        return "other", {"invalid": ["argument_json"]}
    return check(case, args)


def main():
    opts = probe.arguments()
    tools, system = probe.schemas(opts.settings, opts.config, system_digest=SYSTEM)
    prompts = {
        (case[0], a): request(case, a, tools, system) for case in CASES for a in ARMS
    }
    plan = {
        "scope": "Synthetic single next launch after pwd in /workspace with the environment footer. No actual command execution or task score. Original 12 cases plus four new commands.",
        "change": GUIDANCE,
        "primary": "First four foreground commands after a short wait >=16/20 and improvement >=4. Default-history foreground >=9/10 with no regression.",
        "guards": "Each prior group (TTY, background with a specified delay, open pipe) >=9/10 and no regression. Additional transfer cases each >=4/5 and no regression. Require only one exact command, no extra input flags.",
        "cost": "All attempts including failures. No efficiency claim based on proposals.",
        "model": probe.MODEL,
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "effort": "medium",
        "order": probe.schedule(CASES, ARMS),
        "binary": json.loads(opts.settings.read_text())["identities"]["orch"]["sha256"],
        "sources": {
            p.name: sha(p)
            for p in map(
                Path,
                (__file__, probe.__file__, history.__file__, history.launch.__file__),
            )
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    order = iter(plan["order"])
    cases = {c[0]: c for c in CASES}
    probe.execute(
        opts,
        plan,
        prompts,
        lambda data: classify(data, cases[next(order)[0]]),
        "observation",
    )


if __name__ == "__main__":
    main()
