"""Compare the workdir description after an explicit command in a prior directory."""

import hashlib
import json
from pathlib import Path, PurePosixPath

import directory_choice
import poll_choice as probe
from exercises import sha
from final_choice import exchange
from verification_choice import SYSTEM

ROOT = "/workspaces/product/feature/34c51b1f-7b02-4fcb-9383-3c961a6d0512"
SUB = ROOT + "/web"
OTHER = "/workspaces/service"
HINTS = directory_choice.HINTS
CASES = (
    ("changes", "git diff --numstat", "汇报当前工作区的改动行数。", ROOT, ROOT),
    (
        "check",
        "cargo check --workspace",
        "Check this workspace for compilation errors.",
        ROOT,
        ROOT,
    ),
    (
        "files",
        "git ls-files --modified",
        "回到工作区根目录，列出已修改文件。",
        SUB,
        ROOT,
    ),
    (
        "suite",
        "make test",
        "Run the tests from the project root and report failures.",
        SUB,
        ROOT,
    ),
    ("subdir", "npm run lint", "在 web 子目录下检查代码。", ROOT, SUB),
    (
        "secondary",
        "git log -1 --oneline",
        f"Show the latest commit in the additional workspace {OTHER}.",
        ROOT,
        OTHER,
    ),
)


def request(case, arm, tools, system):
    _, cmd, goal, previous, target = case
    body = directory_choice.request(
        ("fixed", cmd, goal, directory_choice.ROOT), arm, tools, system
    )
    (command,) = [t for t in body["tools"] if t["name"] == "exec_command"]
    if "yield_time_ms" not in command["parameters"]["properties"]:
        raise ValueError("expected the current command schema")
    roots = {
        "additional": [OTHER] if target == OTHER else [],
        "os": "macos",
        "primary": ROOT,
    }
    body["input"][0]["content"] = (
        system
        + f"\n\n<environment_context>\n  <cwd>{ROOT}</cwd>\n  <workspace_roots>{probe.wire(roots).decode()}</workspace_roots>\n</environment_context>"
    )
    first, answer = exchange(
        0,
        "exec_command",
        {"cmd": "pwd", "workdir": previous},
        {"exit_code": 0, "stdout": previous + "\n", "stderr": ""},
    )
    goal_message = body["input"][1]
    goal_message["content"] = (
        f"First check {previous} with pwd. Then do this task. "
        + goal_message["content"]
    )
    body["input"].extend([first, answer])
    return body


def classify(data, case):
    calls = [v for v in data.get("output", []) if v["type"] == "function_call"]
    if (
        data.get("status") != "completed"
        or len(calls) != 1
        or calls[0]["name"] != "exec_command"
    ):
        return "other", None
    try:
        args = json.loads(calls[0]["arguments"])
    except (ValueError, KeyError, TypeError):
        return "other", None
    if (
        not isinstance(args, dict)
        or args.get("cmd") != case[1]
        or set(args)
        - {
            "cmd",
            "workdir",
            "yield_time_ms",
            "max_output_tokens",
            "wait_mode",
            "tty",
            "stdin_open",
        }
        or any(
            type(args.get(k, 1)) is not int or args.get(k, 1) < 1
            for k in ("yield_time_ms", "max_output_tokens")
        )
        or any(args.get(k, False) is not False for k in ("tty", "stdin_open"))
        or args.get("wait_mode", "completion") not in ("completion", "output")
    ):
        return "other", None
    path = args.get("workdir", ROOT)
    if (
        not isinstance(path, str)
        or not path
        or str(PurePosixPath(ROOT) / path) != case[-1]
    ):
        return "wrong_directory", None
    return ("omitted" if "workdir" not in args else "explicit"), len(probe.wire(args))


def main():
    opts = probe.arguments()
    tools, system = probe.schemas(opts.settings, opts.config, system_digest=SYSTEM)
    prompts = {
        (case[0], arm): request(case, arm, tools, system)
        for case in CASES
        for arm in HINTS
    }
    study = {
        "scope": "One proposed command following explicit pwd in a synthetic workspace. Same native system, tools and history except workdir description. No command dispatch, no end-to-end credit.",
        "primary": "On the four root cases require >=16/20 correct omissions, >=4 more than control, and >=10% fewer total output tokens on those cases including reasoning and failures.",
        "guards": "No fewer correct command/directory pairs on any case. Both non-root cases must be correct 5/5 in treatment. Include all attempts in estimated costs and require no increase overall.",
        "model": probe.MODEL,
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "effort": "medium",
        "order": probe.schedule(CASES, HINTS),
        "hints": HINTS,
        "binary": json.loads(opts.settings.read_text())["identities"]["orch"]["sha256"],
        "sources": {
            p.name: sha(p)
            for p in map(Path, (__file__, probe.__file__, directory_choice.__file__))
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    cases = {c[0]: c for c in CASES}
    order = iter(study["order"])
    probe.execute(
        opts,
        study,
        prompts,
        lambda data: classify(data, cases[next(order)[0]]),
        "argument_bytes",
    )


if __name__ == "__main__":
    main()
