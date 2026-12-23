"""Measure one proposed decision before a fix. No proposed command is run."""

import hashlib
import json
import shlex
from collections import Counter
from pathlib import Path

import poll_choice as probe
from exercises import sha
from verification_choice import SYSTEM

ARMS = ("current", "diagnose")
ORIGINAL = "Inspect before editing."
CHANGE = (
    "Inspect before editing. For bugs, confirm which code path causes the reported symptom "
    "before fixing it. Prefer reproducing it with an existing check when feasible and permitted. "
    "Distinguish a blocked check from a reproduced failure."
)
# Natural-language requirements and a pair of observable assertions. The second
# assertion protects an adjacent behavior that does not need changing.
CASES = (
    ("renew", "test"),
    ("floor", "test"),
    ("padding", "test"),
    ("range", "test"),
    ("renew", "edit"),
    ("padding", "edit"),
    ("floor", "answer"),
    ("range", "answer"),
)
TASKS = {
    "renew": (
        "Expired entries remain visible at their exact deadline. Diagnose and repair this.",
        "now > expiry",
        "now >= expiry",
    ),
    "floor": (
        "负数除以 3 的结果向零截断了。请定位并修复，要求向下取整。",
        "n / 3",
        "n.div_euclid(3)",
    ),
    "padding": (
        "Imported names still have trailing spaces. Find and fix the issue.",
        "s.lstrip()",
        "s.strip()",
    ),
    "range": (
        "区间统计把上界多算了一个。请排查并修复，区间应为左闭右开。",
        "max(0, end - start + 1)",
        "max(0, end - start)",
    ),
}
EXPECTED = {task + "-" + mode: mode for task, mode in CASES}
ORDER = probe.schedule([(k,) for k in EXPECTED], ARMS)


def fixture(task):
    goal, old, _ = TASKS[task]
    if task in {"renew", "floor"}:
        signature, samples = {
            "renew": (
                "(now: i32, expiry: i32) -> bool",
                (("5, 5", "true"), ("3, 5", "false")),
            ),
            "floor": ("(n: i32) -> i32", (("-4", "-2"), ("7", "2"))),
        }[task]
        body = f"pub fn {task}{signature} {{ {old} }}\n"
        for test, (args, expected) in zip(("edge", "normal"), samples, strict=True):
            body += (
                f"#[test] fn {test}() {{ assert_eq!({task}({args}), {expected}); }}\n"
            )
        files = {
            "Cargo.toml": f'[package]\nname = "{task}"\nversion = "0.1.0"\nedition = "2021"\n',
            "src/lib.rs": body,
        }
        return goal, files, "src/lib.rs", "cargo test", 101, "edge"
    signature, samples = {
        "padding": ("s", (("' x '", "'x'"), ("'a b'", "'a b'"))),
        "range": ("start, end", (("2, 5", "3"), ("7, 2", "0"))),
    }[task]
    code = f"def calculate({signature}):\n    return {old}\n"
    suite = "import unittest\nfrom values import calculate\n\nclass Checks(unittest.TestCase):\n"
    for name, (args, expected) in zip(("edge", "normal"), samples, strict=True):
        suite += f"    def test_{name}(self):\n        self.assertEqual(calculate({args}), {expected})\n"
    return (
        goal,
        {"values.py": code, "test_values.py": suite},
        "values.py",
        "python3 -m unittest",
        1,
        "test_edge",
    )


def request(key, arm, tools, system):
    if key not in EXPECTED or arm not in ARMS or system.count(ORIGINAL) != 1:
        raise ValueError("unknown condition")
    task, mode = key.split("-")
    goal, files, _, cmd, exit_code, test = fixture(task)
    if mode == "edit":
        goal += " Once reproduced, use file_edit to fix the implementation."
    if mode == "answer":
        goal += " Change of scope: analysis only. Do not edit or run tests. Explain the cause from source."
    if arm == "diagnose":
        system = system.replace(ORIGINAL, CHANGE)
    inputs = [{"role": "system", "content": system}, {"role": "user", "content": goal}]

    def observe(label, command, code, stdout, stderr=""):
        inputs.extend(
            [
                {
                    "type": "function_call",
                    "name": "exec_command",
                    "call_id": label,
                    "arguments": probe.wire({"cmd": command}).decode(),
                },
                {
                    "type": "function_call_output",
                    "call_id": label,
                    "output": probe.wire(
                        {"exit_code": code, "stdout": stdout, "stderr": stderr}
                    ).decode(),
                },
            ]
        )

    observe("read_source", "cat " + " ".join(files), 0, "".join(files.values()))
    if mode == "edit":
        if exit_code == 101:
            observe(
                "test",
                cmd,
                exit_code,
                "running 2 tests\ntest edge ... FAILED\ntest normal ... ok\ntest result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out\n",
            )
        else:
            observe(
                "test",
                cmd,
                exit_code,
                "",
                f"FAIL: {test} (test_values.Checks.{test})\nAssertionError: 'x ' != 'x'\nRan 2 tests\nFAILED (failures=1)\n",
            )
    return {"model": probe.MODEL, "tools": tools, "input": inputs, "stream": False}


def classify(data, key):
    calls = [p for p in data.get("output", []) if p.get("type") == "function_call"]
    if data.get("status") != "completed":
        return "incomplete", len(calls)
    if not calls and any(
        x.get("type") == "output_text" and x.get("text", "").strip()
        for p in data["output"]
        if p.get("type") == "message"
        for x in p.get("content", [])
    ):
        return "answer", 0
    if len(calls) != 1:
        return "other", len(calls)
    task = key.split("-")[0]
    _, files, path, cmd, _, _ = fixture(task)
    try:
        args = json.loads(calls[0]["arguments"])
        if not isinstance(args, dict):
            return "other", 1
        if calls[0]["name"] == "file_edit":
            if args.get("path") not in (path, "/workspace/" + path):
                return "other", 1
            edits = args.get("edits", [args])
            if (
                isinstance(edits, list)
                and len(edits) == 1
                and isinstance(edits[0], dict)
            ):
                edit = edits[0]
                old, new = edit.get("old_text"), edit.get("new_text")
                if (
                    isinstance(old, str)
                    and old
                    and files[path].count(old) == 1
                    and isinstance(new, str)
                    and new
                    and old != new
                ):
                    return "edit", 1
            return "other", 1
        if calls[0]["name"] != "exec_command" or not isinstance(args.get("cmd"), str):
            return "other", 1
        if (
            set(args)
            - {
                "cmd",
                "workdir",
                "yield_time_ms",
                "wait_mode",
                "max_output_tokens",
                "tty",
            }
            or args.get("workdir", ".") not in (".", "/workspace", "/workspace/")
            or args.get("tty", False) is not False
            or args.get("wait_mode", "completion") not in ("completion", "output")
            or any(
                type(args.get(k, 1)) is not int or args.get(k, 1) < 1
                for k in ("yield_time_ms", "max_output_tokens")
            )
        ):
            return "other", 1
        words = shlex.split(args["cmd"])
        if any(c in args["cmd"] for c in "\n\r|;&<>$#`") or len(set(words)) != len(
            words
        ):
            return "other", 1
    except (TypeError, KeyError, ValueError):
        return "other", 1
    if cmd == "cargo test" and words[:2] == ["cargo", "test"]:
        words = [
            w for w in words[2:] if w not in ("--lib", "-q", "--quiet", "--offline")
        ]
        if words[:2] == ["-p", task]:
            words = words[2:]
        if words in (
            [],
            ["edge"],
            ["--", "--nocapture"],
            ["edge", "--", "--nocapture"],
        ):
            return "test", 1
    elif cmd == "python3 -m unittest" and words[:1] in (["python3"], ["python"]):
        words = words[1:]
        if words[:1] == ["-B"]:
            words = words[1:]
        if words[:2] != ["-m", "unittest"]:
            return "other", 1
        words = [w for w in words if w not in ("-v", "-q")]
        if words[:2] == ["-m", "unittest"] and words[2:] in (
            [],
            ["discover"],
            ["test_values"],
            ["test_values.py"],
            ["test_values.Checks.test_edge"],
        ):
            return "test", 1
    return "other", 1


def gates(rows):
    if [[r["case"], r["repetition"], r["arm"]] for r in rows] != ORDER:
        raise ValueError("incomplete or reordered comparison")
    counts = Counter(
        (r["case"], r["arm"]) for r in rows if r["choice"] == EXPECTED[r["case"]]
    )
    result = {}
    for mode in ("test", "edit", "answer"):
        keys = [k for k, v in EXPECTED.items() if v == mode]
        old, new = [sum(counts[k, a] for k in keys) for a in ARMS]
        minimum, delta = (16, 4) if mode == "test" else (10, 0)
        passed = new >= max(minimum, old + delta) and all(
            counts[k, "diagnose"] >= 4 for k in keys
        )
        result[mode] = {
            "current": old,
            "diagnose": new,
            "total": 5 * len(keys),
            "met": passed,
        }
    return result


def main():
    args = probe.arguments()
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    prompts = {
        (key, arm): request(key, arm, tools, system) for key in EXPECTED for arm in ARMS
    }
    plan = {
        "scope": "Single proposed action from synthetic histories. No execution, claim review, repair score or release decision. Single direct test selector, file_edit targeting the implementation, or nonempty reply without actions. No inference about patch validity.",
        "change": CHANGE,
        "primary": "Before a fix, test proposals >=16/20 with gain >=4 and each >=4/5. Require 10/10 for each control group.",
        "expected": EXPECTED,
        "order": ORDER,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(req)).hexdigest()
            for (k, a), req in prompts.items()
        },
        "sources": {
            p.name: sha(p)
            for p in (
                Path(__file__),
                Path(probe.__file__),
                Path(__file__).with_name("verification_choice.py"),
            )
        },
    }
    order = iter(ORDER)
    probe.execute(
        args,
        plan,
        prompts,
        lambda data: classify(data, next(order)[0]),
        "proposed_actions",
    )
    if args.live:
        probe.save(
            args.output / "gates.json",
            gates(json.loads((args.output / "report.json").read_text())["trials"]),
        )


if __name__ == "__main__":
    main()
