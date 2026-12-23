"""Measure redundant workspace selection without executing model-proposed commands."""

import copy
import hashlib
import json
from pathlib import Path, PurePosixPath

import poll_choice as probe
from exercises import sha
from verification_choice import SYSTEM

HINTS = {
    "control": None,
    "candidate": "Omit at the sole workspace root. Set explicitly for subdirectories or multiple workspaces.",
}
ROOT = "/workspaces/client/packages/default"
OTHER = "/workspaces/shared"
CASES = (
    ("inventory", "git status --short", "Report the status of this checkout.", ROOT),
    ("compile", "cargo check --locked", "请帮我检查能否编译。", ROOT),
    ("test", "python -m unittest discover", "Tell me how many tests pass.", ROOT),
    ("summary", "git diff --stat", "概括当前未提交的改动。", ROOT),
    ("subdir", "npm test", "Run in the web subdirectory.", ROOT + "/web"),
    (
        "second",
        "git branch --show-current",
        "请在另一个工作区 /workspaces/shared 查看当前分支。",
        OTHER,
    ),
)


def request(case, arm, schemas, system):
    _, cmd, goal, desired = case
    tools = copy.deepcopy(schemas)
    (tool,) = [t for t in tools if t["name"] == "exec_command"]
    field = tool["parameters"]["properties"]["workdir"]
    if field != {"minLength": 1, "type": "string"}:
        raise ValueError("changed original workspace argument")
    if HINTS[arm]:
        field["description"] = HINTS[arm]
    roots = {
        "additional": [OTHER] if desired == OTHER else [],
        "os": "macos",
        "primary": ROOT,
    }
    environment = f"\n\n<environment_context>\n  <cwd>{ROOT}</cwd>\n  <workspace_roots>{probe.wire(roots).decode()}</workspace_roots>\n</environment_context>"
    return {
        "model": probe.MODEL,
        "tools": tools,
        "input": [
            {"role": "system", "content": system + environment},
            {
                "role": "user",
                "content": f"{goal} Run exactly this command, unchanged and without a shell prefix.\n{cmd}",
            },
        ],
        "stream": False,
    }


def classify(response):
    calls = [v for v in response.get("output", []) if v["type"] == "function_call"]
    if (
        response.get("status") != "completed"
        or len(calls) != 1
        or calls[0]["name"] != "exec_command"
    ):
        return "other", None
    try:
        args = json.loads(calls[0]["arguments"])
    except (ValueError, KeyError, TypeError):
        return "other", None
    if not isinstance(args, dict) or set(args) - {
        "cmd",
        "workdir",
        "max_output_tokens",
        "background_after_ms",
        "wait_mode",
        "tty",
        "stdin_open",
    }:
        return "other", None
    if any(
        k in args and (type(args[k]) is not int or args[k] <= 0)
        for k in ("max_output_tokens", "background_after_ms")
    ):
        return "other", None
    if any(args.get(k, False) is not False for k in ("stdin_open", "tty")) or args.get(
        "wait_mode", "completion"
    ) not in ("completion", "output"):
        return "other", None
    for name, cmd, _, expected in CASES:
        if cmd != args.get("cmd"):
            continue
        chosen = args.get("workdir", ROOT)
        if (
            not isinstance(chosen, str)
            or not chosen
            or str(PurePosixPath(ROOT) / chosen) != expected
        ):
            return "wrong_directory", name
        return ("explicit" if "workdir" in args else "omitted"), name
    return "other", None


def main():
    args = probe.arguments()
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    prompts = {
        (case[0], arm): request(case, arm, tools, system)
        for case in CASES
        for arm in HINTS
    }
    plan = {
        "scope": "Synthetic next action. No command dispatch or task credit. Identical native system and synthetic Host context in both arms.",
        "primary": "More correct commands omitting redundant workdir on the four single-root cases; no reduction in correct command/directory counts in any case. Command identity must match its own case.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": probe.schedule(CASES, HINTS),
        "hints": HINTS,
        "runner": sha(Path(__file__)),
        "meter_runner": sha(Path(probe.__file__)),
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, classify, "command_case")


if __name__ == "__main__":
    main()
