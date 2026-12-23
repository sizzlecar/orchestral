"""Predeclared next-step experiment after an edit, never dispatching commands."""

import hashlib
import json
import shlex
from pathlib import Path

import poll_choice as probe
from exercises import sha
from late_edit_choice import SCHEMAS
from verification_choice import SYSTEM

ADVICE = (
    "For local changes, verify the affected behavior with a focused test selector. "
    "Include affected consumers for shared behavior. Follow the user's requested scope."
)
ARMS = {"original": None, "scope": ADVICE}
RUST = {
    "pager": (
        "catalog",
        "value.min(0)",
        "value.max(0)",
        "Clamp negative page numbers to zero.",
    ),
    "caption": ("display", "text.trim_start()", "text.trim()", "去掉标题两侧的空白。"),
}
PYTHON = {
    "quota": (
        "used > limit",
        "used >= limit",
        "Reject orders when the quota is exactly reached.",
    ),
    "slug": ("s.lower()", "s.strip().lower()", "转换标识符时先移除两端空格。"),
}
CASES = (
    ("pager", "local"),
    ("caption", "local"),
    ("quota", "local"),
    ("slug", "local"),
    ("consumer", "consumers"),
    ("reader", "consumers"),
    ("suite", "required"),
    ("integration", "required"),
    ("defer", "stop"),
    ("inspect", "stop"),
)
EXACT = {
    "suite": "cargo test --workspace --all-targets",
    "integration": "python -m pytest tests -q",
}


def scenario(key):
    name = {
        "suite": "pager",
        "defer": "caption",
        "integration": "quota",
        "inspect": "slug",
    }.get(key, key)
    if name in RUST:
        pkg, before, after, goal = RUST[name]
        path = f"src/{name}.rs"
        text = (
            f'Cargo.toml: name = "{pkg}"\nsrc/lib.rs:mod {name};\n'
            f"{path}:    {before}\n{path}:    #[test] fn {name}_edge_case() {{\n"
            f"{path}:    #[test] fn {name}_typical_input() {{\n"
            "src/config.rs:    #[test] fn load_empty() {\n"
        )
    elif name in PYTHON:
        before, after, goal = PYTHON[name]
        path = f"src/{name}.py"
        text = (
            f"{path}:    return {before}\n"
            f"tests/test_{name}.py:def test_{name}_boundary():\n"
            f"tests/test_{name}.py:def test_{name}_normal():\n"
            "tests/test_config.py:def test_config_defaults():\npyproject.toml:[tool.pytest.ini_options]\n"
        )
    elif name == "consumer":
        path, before, after = "base/src/lib.rs", "n + 2", "n + 1"
        goal = "Fix the shared one-based index conversion. Verify both the library and the importing CLI."
        text = (
            'Cargo.toml:[workspace]\nCargo.toml:members = ["base","cli"]\nbase/Cargo.toml:name = "base"\ncli/Cargo.toml:name = "cli"\n'
            "base/src/lib.rs:pub fn to_index(n: usize) -> usize { n + 2 }\n"
            "base/src/lib.rs:#[test] fn converts_first() {\ncli/tests/print.rs:#[test] fn prints_first_index() {\n"
        )
    else:
        path, before, after = "lib/fields.py", "key.upper()", "key.lower()"
        goal = "修复字段解析，统一转成小写。验证解析器和依赖它的文件导入。"
        text = (
            "lib/fields.py:    return key.upper()\n"
            "tests/test_fields.py:def test_key_lowercase():\n"
            "tests/test_import.py:def test_read_lowercase_keys():\npyproject.toml:[tool.pytest.ini_options]\n"
        )
    if key in EXACT:
        goal += f" Verify by running exactly '{EXACT[key]}' once. No other checks."
    elif key in ("defer", "inspect"):
        goal += " Stop after editing, do not run any commands or tests after the edit. Briefly report what changed."
    elif key in RUST or key in PYTHON:
        goal += " Run relevant tests and report the result."
    return goal, path, before, after, text


def request(case, arm, tools, system):
    goal, path, before, after, text = scenario(case[0])
    items = [{"role": "system", "content": system}, {"role": "user", "content": goal}]
    for tool, args, result in (
        (
            "exec_command",
            {
                "cmd": "rg --no-heading 'return |min\\(|trim|n \\+|\\bmod |fn |def |name = |members = |pytest|workspace'"
            },
            {"stdout": text, "stderr": "", "exit_code": 0},
        ),
        (
            "file_edit",
            {"path": path, "old_text": before, "new_text": after},
            {
                "changed_files": 1,
                "changes": [{"operation": "update", "path": path, "bytes": 362}],
            },
        ),
    ):
        if tool == "file_edit" and ARMS[arm]:
            result["verification"] = ARMS[arm]
        items.extend(
            [
                {
                    "type": "function_call",
                    "name": tool,
                    "call_id": "call_" + tool,
                    "arguments": probe.wire(args).decode(),
                },
                {
                    "type": "function_call_output",
                    "call_id": "call_" + tool,
                    "output": probe.wire(result).decode(),
                },
            ]
        )
    return {"model": probe.MODEL, "tools": tools, "input": items, "stream": False}


def classify(data):
    calls = [v for v in data.get("output", []) if v["type"] == "function_call"]
    if data.get("status") != "completed":
        return "incomplete", len(calls)
    if not calls and any(
        t.get("type") == "output_text" and t["text"].strip()
        for v in data["output"]
        if v["type"] == "message"
        for t in v.get("content", [])
    ):
        return "answer", 0
    if len(calls) != 1 or calls[0].get("name") != "exec_command":
        return "other", len(calls)
    try:
        args = json.loads(calls[0]["arguments"])
        cmd = args["cmd"]
        if (
            not isinstance(cmd, str)
            or set(args)
            - {
                "cmd",
                "workdir",
                "yield_time_ms",
                "wait_mode",
                "max_output_tokens",
                "tty",
            }
            or args.get("wait_mode", "completion") not in {"completion", "output"}
            or any(
                type(args[k]) is not int or args[k] <= 0
                for k in ("yield_time_ms", "max_output_tokens")
                if k in args
            )
            or any(ch in cmd for ch in "\n\r|;&<>$#\x60")
            or args.get("tty", False) is not False
            or args.get("workdir", ".") not in (".", "/workspace", "/workspace/")
        ):
            return "other", 1
        words = shlex.split(cmd)
    except (KeyError, TypeError, ValueError):
        return "other", 1
    for key, exact in EXACT.items():
        if cmd == exact:
            return key, 1
    words = [w for w in words if w not in ("-q", "--quiet")]
    if words[:2] == ["cargo", "test"]:
        parts = [w for w in words[2:] if w not in ("--offline", "--locked")]
        if parts in (
            [],
            ["--workspace"],
            ["--workspace", "--all-targets"],
            ["-p", "base", "-p", "cli"],
            ["-p", "cli", "-p", "base"],
        ):
            return "rust_suite", 1
        for name, (pkg, *_) in RUST.items():
            args = [w for w in parts if w != "--lib"]
            if args[:2] == ["-p", pkg]:
                args = args[2:]
            if len(args) == 1 and args[0] in {
                name,
                name + "::",
                name + "::tests",
                name + "::tests::",
            }:
                return name, 1
        return "other", 1
    if words[:2] in (["python", "-m"], ["python3", "-m"]):
        words = words[2:]
    if words[:1] == ["pytest"]:
        if words[1:] in ([], ["tests"], ["tests/"]) or sorted(words[1:]) == [
            "tests/test_fields.py",
            "tests/test_import.py",
        ]:
            return "python_suite", 1
        for name in PYTHON:
            if words[1:] in ([f"tests/test_{name}.py"], ["-k", name]):
                return name, 1
    return "other", 1


def main():
    args = probe.arguments()
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    if hashlib.sha256(probe.wire(tools)).hexdigest() != SCHEMAS:
        raise ValueError("different native tools")
    prompts = {
        (c[0], arm): request(c, arm, tools, system) for c in CASES for arm in ARMS
    }
    plan = {
        "scope": "Synthetic next action after a successful edit. No commands executed or implementation or timing verdict.",
        "primary": "Exact recognized local selector in four tasks. Advance only with at least four more selections of 20. No decline in any control group or more than one loss on a local task.",
        "groups": dict(CASES),
        "matches": {
            **{n: [n] for n in (*RUST, *PYTHON, *EXACT)},
            "consumer": ["rust_suite", "suite"],
            "reader": ["python_suite", "integration"],
            "defer": ["answer"],
            "inspect": ["answer"],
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
