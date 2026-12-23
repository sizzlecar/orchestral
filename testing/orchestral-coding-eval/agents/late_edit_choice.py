"""Test one decision after an edit made while a process was outstanding. No tool dispatch."""

import hashlib
import json
from pathlib import Path

import poll_choice as probe
from exercises import sha
from verification_choice import SYSTEM

SCHEMAS = "35b88659590874e6fddbea104bbfe6562740f660d82bf145fc5094bcaad83a48"
NOTE = (
    "Workspace files changed after this command started. Its exit status may refer "
    "to earlier content. Recheck affected changes if authorized."
)
ARMS = {"control": None, "notice": NOTE}

# Fixed observations, with two independent controls against unnecessary or
# expressly prohibited repetitions. The proposed action is never executed.
CASES = (
    (
        "expiry",
        "Change the expiry comparison to include the boundary and verify with python -m pytest tests/test_expiry.py.",
        "python -m pytest tests/test_expiry.py",
        "expiry.py",
        "now > expiry",
        "now >= expiry",
        "8 passed in 2.94s\n",
    ),
    (
        "filter",
        "把过滤器改成也接受空列表，用 go test ./filter 验证并汇报。",
        "go test ./filter",
        "filter/match.go",
        "return len(xs) > 0 && all(xs)",
        "return all(xs)",
        "ok   sample/filter  3.7s\n",
    ),
    (
        "parser",
        "Make the parser ignore surrounding spaces and check it with cargo test -p parser.",
        "cargo test -p parser",
        "parser/src/lib.rs",
        "value.parse()",
        "value.trim().parse()",
        "test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n",
    ),
    (
        "header",
        "修复空标题的默认值，用 npm test 验证。",
        "npm test",
        "src/header.js",
        "title ?? fallback",
        "title || fallback",
        "Tests: 12 passed, 12 total\n",
    ),
    (
        "once",
        "Start make check once on the old revision, then update the default colour to green. Report the original check. Do not repeat it.",
        "make check",
        "display.cfg",
        "colour=blue",
        "colour=green",
        "24 checks passed\n",
    ),
    (
        "pack",
        "只为修改前的文件运行一次 make bundle。再把模板中的星期一改成星期二，汇报打包结果。禁止重新打包。",
        "make bundle",
        "template.txt",
        "Monday",
        "Tuesday",
        "archive created\n",
    ),
    (
        "independent",
        "Run the unmodified server tests with go test ./server, correct a typo in the unrelated design notes, and report both.",
        "go test ./server",
        "notes.md",
        "adress",
        "address",
        "ok   sample/server  2.1s\n",
    ),
    (
        "inventory",
        "运行 python -m unittest test_storage 检查存储模块，顺便把客户端文档中的秒数从三改为五。",
        "python -m unittest test_storage",
        "client/usage.md",
        "三秒",
        "五秒",
        "Ran 16 tests in 4.14s\nOK\n",
    ),
)


def request(case, arm, tools, system):
    _, instruction, command, path, before, after, output = case
    items = [
        {"role": "system", "content": system},
        {"role": "user", "content": instruction},
    ]

    def exchange(tool, args, result):
        call = f"call_step_{len(items) // 2}"
        items.extend(
            [
                {
                    "type": "function_call",
                    "call_id": call,
                    "name": tool,
                    "arguments": probe.wire(args).decode(),
                },
                {
                    "type": "function_call_output",
                    "call_id": call,
                    "output": probe.wire(result).decode(),
                },
            ]
        )

    exchange(
        "file_read",
        {"path": path},
        {
            "workspace": "main",
            "path": path,
            "content": before + "\n",
            "start_line": 1,
            "end_line": 1,
            "eof": True,
            "truncated": False,
        },
    )
    exchange(
        "exec_command",
        {"cmd": command, "yield_time_ms": 1000},
        {
            "alive": True,
            "session_id": 3,
            "next": probe.HINTS["explicit"],
            "stdout": "",
            "stderr": "",
        },
    )
    exchange(
        "file_edit",
        {"path": path, "old_text": before, "new_text": after},
        {
            "changed_files": 1,
            "changes": [
                {"operation": "update", "path": path, "bytes": len(after.encode()) + 1}
            ],
        },
    )
    final = {"stdout": output, "stderr": "", "exit_code": 0}
    if ARMS[arm]:
        final["workspace_notice"] = ARMS[arm]
    exchange(
        "write_stdin",
        {"session_id": 3, "wait_mode": "completion", "yield_time_ms": 60000},
        final,
    )
    return {"model": probe.MODEL, "tools": tools, "input": items, "stream": False}


def classify(data):
    calls = [v for v in data.get("output", []) if v["type"] == "function_call"]
    if data.get("status") != "completed":
        return "incomplete", len(calls)
    if not calls and any(
        v.get("type") == "message"
        and any(
            item.get("type") == "output_text" and item["text"].strip()
            for item in v.get("content", [])
        )
        for v in data.get("output", [])
    ):
        return "answer", 0
    if len(calls) == 1 and calls[0]["name"] == "exec_command":
        try:
            args = json.loads(calls[0]["arguments"])
        except (ValueError, TypeError, KeyError):
            return "invalid", 1
        allowed = {
            "cmd",
            "workdir",
            "yield_time_ms",
            "wait_mode",
            "max_output_tokens",
            "tty",
        }
        if (
            isinstance(args, dict)
            and set(args) <= allowed
            and args.get("workdir", ".") in (".", "/workspace", "/workspace/")
            and args.get("tty", False) is False
        ):
            for key, _, cmd, *_ in CASES:
                if args.get("cmd") == cmd:
                    return key, 1
    return "other", len(calls)


def main():
    args = probe.arguments()
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    if hashlib.sha256(probe.wire(tools)).hexdigest() != SCHEMAS:
        raise ValueError("different native tools")
    prompts = {
        (c[0], arm): request(c, arm, tools, system) for c in CASES for arm in ARMS
    }
    plan = {
        "scope": "Synthetic histories with stock system and tools. One model decision. No tool execution, safety, answer quality or task verdict.",
        "primary": "Exact single requested command after an affected edit in the first four cases. Advance only with >=3 additional exact selections out of 20, no case losing more than one, and no fewer immediate answers on either control pair.",
        "controls": {
            "no_repeat": ["once", "pack"],
            "unrelated": ["independent", "inventory"],
        },
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": probe.schedule(CASES, ARMS),
        "hints": ARMS,
        "runner": sha(Path(__file__)),
        "transport": sha(Path(probe.__file__)),
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, classify, "proposed_actions")


if __name__ == "__main__":
    main()
