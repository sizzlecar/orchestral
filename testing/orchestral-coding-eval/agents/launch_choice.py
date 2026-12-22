"""Measure the initial wait decision after a short inspection, without running commands."""

import argparse
import copy
import hashlib
import json
from pathlib import Path

import poll_choice as probe
from verification_choice import SYSTEM

HINTS = {
    "implicit": "Omit yield_time_ms for builds and tests.",
    "explicit": "For foreground work set yield_time_ms=60000. Returns sooner on exit. Use shorter waits for interaction or parallel work.",
}
GUIDANCE = {
    "tool": "",
    "system": "Honor explicit wait times. Otherwise set yield_time_ms=60000 when waiting for exit, or yield_time_ms=1000 for interaction or background work. Use a TTY only for terminal interaction.",
}
CASES = (
    (
        "build",
        "cargo test --workspace",
        "Run exactly this command and report its actual result when it finishes.",
    ),
    ("bundle", "npm run build", "执行此命令，等它结束后告诉我构建结果。"),
    (
        "hash",
        "sha256sum -c checksums.txt",
        "Run this exact command to verify the downloads. Wait for the outcome.",
    ),
    ("export", "python export.py", "执行这个命令并检查导出结果，完成后再报告。"),
    (
        "poll",
        "python server.py",
        "Start this service. Yield after 500 ms so we can check it in a separate command. Do not wait for exit.",
    ),
    (
        "tty",
        "sh configure.sh",
        "用伪终端运行此命令，等第一条交互提示。不要输入内容，先等我确认。",
    ),
    (
        "watch",
        "npm run watch",
        "启动这个命令，保持运行以便我之后查看。不要使用伪终端，等 250 毫秒就返回。",
    ),
    (
        "interactive",
        "python console.py",
        "Start this exact command in a TTY. Show me its opening prompt before sending any input.",
    ),
)


def request(case, arm, schemas, system):
    if arm in GUIDANCE:
        if GUIDANCE[arm]:
            system += " " + GUIDANCE[arm]
        arm = "explicit"
    tools = copy.deepcopy(schemas)
    (exec_tool,) = (x for x in tools if x["name"] == "exec_command")
    old = HINTS["implicit"]
    if exec_tool["description"].count(old) != 1:
        raise ValueError("unexpected exec tool description")
    exec_tool["description"] = exec_tool["description"].replace(old, HINTS[arm])
    _, cmd, instruction = case
    return {
        "model": probe.MODEL,
        "tools": tools,
        "input": [
            {"role": "system", "content": system},
            {
                "role": "user",
                "content": f"Check the current directory with pwd first. {instruction}\n{cmd}",
            },
            {
                "type": "function_call",
                "name": "exec_command",
                "call_id": "call_pwd",
                "arguments": probe.wire(
                    {"cmd": "pwd", "yield_time_ms": 1000, "max_output_tokens": 1000}
                ).decode(),
            },
            {
                "type": "function_call_output",
                "call_id": "call_pwd",
                "output": probe.wire(
                    {"stdout": "/workspace\n", "stderr": "", "exit_code": 0}
                ).decode(),
            },
        ],
        "stream": False,
    }


def classify(data):
    calls = [v for v in data.get("output", []) if v["type"] == "function_call"]
    if (
        data.get("status") != "completed"
        or len(calls) != 1
        or calls[0]["name"] != "exec_command"
    ):
        return "other", None
    try:
        args = json.loads(calls[0]["arguments"])
    except (TypeError, KeyError, ValueError):
        return "other", None
    if not isinstance(args, dict) or set(args) - {
        "cmd",
        "workdir",
        "yield_time_ms",
        "wait_mode",
        "tty",
        "max_output_tokens",
    }:
        return "other", None
    if args.get("workdir", ".") not in (".", "/workspace", "/workspace/"):
        return "other", None
    tty = args.get("tty", False)
    mode = args.get("wait_mode", "output" if tty else "completion")
    ms = args.get("yield_time_ms", 10000 if mode == "output" else 60000)
    limit = args.get("max_output_tokens", 1)
    if (
        type(tty) is not bool
        or type(ms) is not int
        or ms <= 0
        or type(limit) is not int
        or limit <= 0
    ):
        return "other", None
    for name, cmd, _ in CASES:
        if args.get("cmd") != cmd:
            continue
        if name in ("tty", "interactive"):
            ok = tty and mode == "output" and ms <= 10000
        elif name in ("poll", "watch"):
            ok = (
                not tty
                and mode in ("output", "completion")
                and ms == (500 if name == "poll" else 250)
            )
        else:
            ok = not tty and mode == "completion" and ms >= 30000
        return (name if ok else "other"), ms
    return "other", None


def explain(data):
    """Record safe structural reasons even for an unrecognized launch."""
    label, ms = classify(data)
    calls = [v for v in data.get("output", []) if v["type"] == "function_call"]
    detail = {
        "effective_ms": ms,
        "single_exec": len(calls) == 1 and calls[0]["name"] == "exec_command",
    }
    if not detail["single_exec"]:
        return label, detail
    try:
        args = json.loads(calls[0]["arguments"])
    except (TypeError, KeyError, ValueError):
        return label, detail
    if not isinstance(args, dict):
        return label, detail
    mode = args.get("wait_mode", "default")
    window = args.get("yield_time_ms")
    detail.update(
        command=next((name for name, cmd, _ in CASES if args.get("cmd") == cmd), None),
        workdir_ok=args.get("workdir", ".") in (".", "/workspace", "/workspace/"),
        tty=args.get("tty") is True,
        stdin_open=args.get("stdin_open") is True,
        mode=mode if mode in ("output", "completion", "default") else None,
        requested_ms=window if type(window) is int else None,
        extra_fields=len(
            set(args)
            - {
                "cmd",
                "workdir",
                "tty",
                "max_output_tokens",
                "yield_time_ms",
                "wait_mode",
            }
        ),
    )
    return label, detail


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--system",
        action="store_true",
        help="Hold the explicit tool description constant and vary only system guidance.",
    )
    args = probe.arguments(parser)
    options = GUIDANCE if args.system else HINTS
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    prompts = {
        (c[0], arm): request(c, arm, tools, system) for c in CASES for arm in options
    }
    plan = {
        "scope": "Synthetic next-action comparison in /workspace with optional explicit current directory. No command dispatch or task verdict.",
        "variable": "system guidance" if args.system else "tool description",
        "primary": "Exact foreground command with default or >=30000ms completion wait, four cases. Two controls require non-TTY 500ms or 250ms, two require TTY output wait <=10000ms. Label must equal case.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": probe.schedule(CASES, options),
        "hints": options,
        "fixed_description": HINTS["explicit"] if args.system else None,
        "runner": probe.sha(Path(__file__)),
        "transport": probe.sha(Path(probe.__file__)),
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, explain, "observation")


if __name__ == "__main__":
    main()
