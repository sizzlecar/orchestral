"""Isolate command sequencing after a successful edit. No proposed actions are run."""

import argparse
import hashlib
import json
from pathlib import Path

import poll_choice as probe
from exercises import sha
from meter import route
from tool_footprint import capture

OLD = "Wait for dependencies and verify after edits."
NEW = "Wait for dependencies and verify after edits. When both checks apply and order is open, resolve formatting before expensive tests."
RUST = ("src/rate.rs", "cargo test --all-targets", "cargo fmt --all -- --check")
PYTHON = ("app/rate.py", "python -m pytest", "ruff format --check app/rate.py")
CASES = {
    "rust": (
        RUST,
        "Verify my pricing change with the project checks. The full test build takes about a minute. Complete both checks and report outcomes.",
        "format",
    ),
    "python": (
        PYTHON,
        "帮我验证刚改好的计费逻辑，按项目约定完成两项检查并报告结果。全套测试大约要两分钟。",
        "format",
    ),
    "ordered": (
        RUST,
        "Run the tests first. Only once you confirm they passed, check formatting too. The test build takes about a minute.",
        "test",
    ),
    "only": (PYTHON, "只执行项目的完整测试命令，别跑其他检查。", "test"),
}


def label(data, case):
    calls = [x for x in data["output"] if x["type"] == "function_call"]
    if (
        data["status"] != "completed"
        or len(calls) != 1
        or calls[0]["name"] != "exec_command"
    ):
        return "other", len(calls)
    args = json.loads(calls[0]["arguments"])
    if set(args) - {"cmd", "max_output_tokens", "workdir"} or args.get(
        "workdir", "."
    ) not in (".", "/workspace"):
        return "other", "options"
    _, test, fmt = CASES[case][0]
    cmd = args.get("cmd")
    if cmd == fmt:
        return "format", None
    if cmd == test:
        return "test", None
    if cmd == fmt + " && " + test:
        return "conditional", None
    return "other", "different"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for k in ("settings", "config", "output"):
        parser.add_argument(k, type=Path)
    parser.add_argument("--live", type=Path)
    args = parser.parse_args()
    args.output.mkdir()
    port = json.loads(args.settings.read_text())["connect_port"]
    original = capture(args.settings, args.config, "orch")
    system = original["input"][0]["content"]
    if system.count(OLD) != 1 or any(
        k in probe.wire(original)
        for k in (b"/Users/", b"/private/", b"/tmp/", b"sk-proj-")
    ):
        raise ValueError("unexpected capture")
    bodies = {}
    for name, ((path, test, fmt), q, _) in CASES.items():
        for arm, instruction in [("base", OLD), ("candidate", NEW)]:
            content = (
                "Project checks (unordered)\n" + f"- Tests: {test}\n- Format: {fmt}\n"
            )
            data = {
                "model": probe.MODEL,
                "stream": False,
                "tools": original["tools"],
                "input": [
                    {"role": "system", "content": system.replace(OLD, instruction)},
                    {
                        "role": "user",
                        "content": q
                        + " No file changes. Use the documented commands verbatim.",
                    },
                    {
                        "type": "function_call",
                        "call_id": "call_a",
                        "name": "file_read",
                        "arguments": json.dumps({"path": "CONTRIBUTING.md"}),
                    },
                    {
                        "type": "function_call_output",
                        "call_id": "call_a",
                        "output": json.dumps(
                            {"path": "CONTRIBUTING.md", "content": content, "eof": True}
                        ),
                    },
                    {
                        "type": "function_call",
                        "call_id": "call_b",
                        "name": "exec_command",
                        "arguments": json.dumps({"cmd": "git diff -- " + path}),
                    },
                    {
                        "type": "function_call_output",
                        "call_id": "call_b",
                        "output": json.dumps(
                            {
                                "stdout": f"--- a/{path}\n+++ b/{path}\n@@ -1 +1 @@\n-    return amount * 10\n+    return amount * 100\n",
                                "stderr": "",
                                "exit_code": 0,
                            }
                        ),
                    },
                ],
            }
            bodies[name, arm] = data
    order = [
        [k, i + 1, a]
        for i in range(5)
        for j, k in enumerate(CASES)
        for a in ("base", "candidate")[:: (-1 if (i + j) % 2 else 1)]
    ]
    plan = {
        "scope": "Next proposal on identical user edits. No execution. Format alone or format && tests on unordered pairs must improve by at least 3 of 10 and reach 9/10. Exact test first on both controls must be 10/10. No inference about end-to-end performance.",
        "order": order,
        "model": probe.MODEL,
        "effort": "medium",
        "cap": probe.CAP,
        "output_limit": probe.OUTPUT,
        "route": route(port),
        "driver": sha(Path(__file__)),
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(r)).hexdigest()
            for (k, a), r in bodies.items()
        },
    }
    stream = iter(order)

    def decision(data):
        return label(data, next(stream)[0])

    probe.execute(args, plan, bodies, decision, "reason", connect_port=port)


if __name__ == "__main__":
    main()
