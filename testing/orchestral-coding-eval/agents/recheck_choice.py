"""Measure whether a successful local edit prompts reuse of an already failing, scoped test suite."""

import argparse
import hashlib
import json
from pathlib import Path

import poll_choice as probe
import scope_choice as cases
from exercises import sha
from meter import route
from tool_footprint import capture, sanitize

OLD = "Wait for dependencies and verify after edits."
NEW = (
    OLD + " If a focused check reproduced a local bug and covers nearby regressions, "
    "rerun that check after the fix. Broaden verification for affected callers, uncertainty or explicit requirements."
)
PANELS = {
    "rust": ("pager", "caption", "consumer", "suite", "defer"),
    "python": ("quota", "slug", "reader", "integration", "inspect"),
}


def failed_case(key):
    name = {
        "suite": "pager",
        "defer": "caption",
        "integration": "quota",
        "inspect": "slug",
    }.get(key, key)
    if name in cases.RUST or name == "consumer":
        if name == "consumer":
            cmd = "cargo test -p base"
            labels = ["converts_first"]
        else:
            cmd = f"cargo test -p {cases.RUST[name][0]} {name}"
            labels = [
                f"{name}::tests::{name}_{tag}" for tag in ("edge_case", "typical_input")
            ]
        stdout = (
            f"running {len(labels)} tests\n"
            + "".join(
                f"test {label} ... {'ok' if i else 'FAILED'}\n"
                for i, label in enumerate(labels)
            )
            + f"\nfailures:\n    {labels[0]}\n\ntest result: FAILED. {len(labels) - 1} passed; 1 failed; 0 ignored; 0 measured; 24 filtered out; finished in 0.02s\n"
        )
        return cmd, {
            "stdout": stdout,
            "stderr": "error: test failed\n",
            "exit_code": 101,
        }
    if name == "reader":
        name, label = "fields", "test_key_lowercase"
    else:
        label = f"test_{name}_boundary"
    path = f"tests/test_{name}.py"
    count = "" if name == "fields" else ", 1 passed"
    return f"python -m pytest {path} -q", {
        "stdout": f"FAILED {path}::{label} - AssertionError\n1 failed{count} in 0.04s\n",
        "stderr": "",
        "exit_code": 1,
    }


def request(key, arm, tools, system):
    body = cases.request(
        (key,), "original", tools, system.replace(OLD, OLD if arm == "base" else NEW)
    )
    cmd, result = failed_case(key)
    items = body["input"]
    if key in cases.EXACT:
        items[1]["content"] = items[1]["content"].replace(
            " Verify by running exactly", " After the edit, verify by running exactly"
        )
    items[1]["content"] = (
        "A project check already failed as shown in the transcript. "
        + items[1]["content"]
    )
    items[-2:-2] = [
        {
            "type": "function_call",
            "name": "exec_command",
            "call_id": "call_reproduction",
            "arguments": probe.wire({"cmd": cmd}).decode(),
        },
        {
            "type": "function_call_output",
            "call_id": "call_reproduction",
            "output": probe.wire(result).decode(),
        },
    ]
    return body


def classify(data, key):
    calls = [v for v in data["output"] if v["type"] == "function_call"]
    single = cases.classify(data)[0]
    if not calls or data["status"] != "completed":
        return ("stop" if single == "answer" else "other"), []
    tags = []
    for call in calls:
        tag = cases.classify({"status": "completed", "output": [call]})[0]
        if call["name"] == "exec_command":
            args = json.loads(call["arguments"])
            cmd = args.get("cmd")
            if set(args) - {"cmd", "max_output_tokens", "workdir"} or args.get(
                "workdir", "."
            ) not in (".", "/workspace", "/workspace/"):
                tag = "options"
            elif cmd in (
                "git diff",
                "git diff --check",
                "git status --short",
                "cargo fmt --all -- --check",
            ):
                tag = "inspect"
            elif cmd in ("cargo test -p base", "cargo test -p cli"):
                tag = cmd.split()[-1]
            elif cmd in (
                "python -m pytest tests/test_fields.py -q",
                "python -m pytest tests/test_import.py -q",
            ):
                tag = "fields" if "fields" in cmd else "import"
        tags.append(tag)
    tests = [t for t in tags if t != "inspect"]
    if key in cases.EXACT and tags == [key]:
        return "required", tags
    if (key in cases.RUST or key in cases.PYTHON) and tests == [key]:
        return "focused", tags
    if key == "consumer" and (
        tests in (["rust_suite"], ["suite"]) or sorted(tests) == ["base", "cli"]
    ):
        return "both", tags
    if key == "reader" and (
        tests in (["python_suite"], ["integration"])
        or sorted(tests) == ["fields", "import"]
    ):
        return "both", tags
    return "other", tags


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--panel", required=True, choices=PANELS)
    args = probe.arguments(p)
    cfg = json.loads(args.settings.read_bytes())
    port = cfg["connect_port"]
    system, tools = sanitize(
        capture(args.settings, args.config, "orch"), Path(cfg["tools"]["pi"])
    )
    if system.count(OLD) != 1:
        raise ValueError("prompt changed")
    keys = PANELS[args.panel]
    order = probe.schedule([(k,) for k in keys], ("base", "candidate"))
    prompts = {
        (k, a): request(k, a, tools, system)
        for k in keys
        for a in ("base", "candidate")
    }
    plan = {
        "scope": "Fixed failed tests followed by a local edit. Next action only. No commands executed, no task credit.",
        "primary": "Evaluate both panels together. Need >=16/20 focused local suites and gain >=4. No local case loses more than one. Require both consumers >=8/10 without decline, exact commands 10/10 and stop 10/10.",
        "panel": args.panel,
        "order": order,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "cap": probe.CAP,
        "route": route(port),
        "candidate": NEW,
        "client": cfg["identities"]["orch"]["sha256"],
        "drivers": [sha(Path(s)) for s in (__file__, cases.__file__, probe.__file__)],
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    stream = iter(order)
    probe.execute(
        args,
        plan,
        prompts,
        lambda data: classify(data, next(stream)[0]),
        "tags",
        connect_port=port,
    )


if __name__ == "__main__":
    main()
