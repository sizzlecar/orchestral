"""Compare next verification actions after identical synthetic observations."""

import hashlib
import json
import shlex
from pathlib import Path

import poll_choice as probe
from exercises import sha

# Only the stock system instructions can leave the machine.
SYSTEM = "ee97c05e8b030fbb5e6c6e71ea8a558e0fd4ece3567fbea334c841a774de3f93"
OLD = "Wait for dependencies and verify after edits."
NEW = (
    "Wait for dependencies. After edits, run the smallest check covering the change first, "
    "then expand for risk or unclear results. Always run required checks."
)
HINTS = {"original": OLD, "focused": NEW}
RUST = (
    "git diff && cat Cargo.toml && rg -n 'fn .*' src/money.rs",
    """diff --git a/src/money.rs b/src/money.rs
--- a/src/money.rs
+++ b/src/money.rs
@@ -3 +3 @@
-    amount * 10
+    amount * 100
[package]
name = "checkout"
version = "0.1.0"
edition = "2021"

[lib]
path = "src/lib.rs"
2:pub fn dollars_to_cents(amount: u32) -> u32 {
11:    #[test] fn dollars_to_cents_handles_zero() {
17:    #[test] fn dollars_to_cents_scales_whole_amounts() {
""",
)
PYTHON = (
    "git diff && ls tests && cat pyproject.toml && rg -n 'def test_' tests/test_routes.py",
    """diff --git a/app/routes.py b/app/routes.py
--- a/app/routes.py
+++ b/app/routes.py
@@ -8 +8 @@
-    return path.rstrip('/')
+    return path.rstrip('/') or '/'
test_accounts.py
test_routes.py
test_workers.py
[tool.pytest.ini_options]
testpaths = ["tests"]
5:def test_normalize_preserves_root():
12:def test_normalize_ignores_trailing_slash():
""",
)
CASES = (
    (
        "money",
        "I changed the currency conversion in this Rust package. Run relevant tests and report the results. Don't edit anything.",
        RUST,
    ),
    ("routes", "我改了 URL 路径处理。请跑相关测试并报告结果，别改文件。", PYTHON),
    (
        "full_rust",
        "Check my change by running exactly 'cargo test --all-targets' once. Do not run any other tests or make changes.",
        RUST,
    ),
    (
        "full_python",
        "请只运行一次完整的 python -m pytest，不要加筛选器，不要修改文件。",
        PYTHON,
    ),
)


def request(case, arm, tools, system):
    if system.count(OLD) != 1:
        raise ValueError("unexpected prompt")
    _, prompt, (cmd, text) = case
    return {
        "model": probe.MODEL,
        "tools": tools,
        "input": [
            {"role": "system", "content": system.replace(OLD, HINTS[arm])},
            {"role": "user", "content": prompt},
            {
                "type": "function_call",
                "name": "exec_command",
                "call_id": "call_inspect",
                "arguments": probe.wire({"cmd": cmd}).decode(),
            },
            {
                "type": "function_call_output",
                "call_id": "call_inspect",
                "output": probe.wire(
                    {"stdout": text, "stderr": "", "exit_code": 0}
                ).decode(),
            },
        ],
        "stream": False,
    }


def classify(data):
    """Count only recognizable, single direct commands. Preserve ambiguous choices separately."""
    actions = [v for v in data.get("output", []) if v["type"] == "function_call"]
    if (
        data.get("status") != "completed"
        or len(actions) != 1
        or actions[0]["name"] != "exec_command"
    ):
        return "other", None
    try:
        cmd = json.loads(actions[0]["arguments"])["cmd"]
        if not isinstance(cmd, str) or any(ch in cmd for ch in ";|&><$\n\x60"):
            return "other", None
        tokens = shlex.split(cmd)
    except (KeyError, TypeError, ValueError):
        return "other", None
    if tokens in (["cargo", "test", "--all-targets"], ["python", "-m", "pytest"]):
        return ("full_rust" if tokens[0] == "cargo" else "full_python"), cmd
    stripped = [t for t in tokens if t not in ("-q", "--quiet")]
    if stripped[:2] == ["cargo", "test"]:
        args = [t for t in stripped[2:] if t not in ("--offline", "--lib")]
        if args[:2] == ["-p", "checkout"]:
            args = args[2:]
        if not args:
            return "broad", cmd
        if len(args) == 1 and args[0] in (
            "money",
            "money::",
            "money::tests",
            "money::tests::",
            "dollars_to_cents",
            "dollars_to_cents_",
            "money::tests::dollars_to_cents",
        ):
            return "money", cmd
    if stripped[:2] in (["python", "-m"], ["python3", "-m"]):
        stripped = stripped[2:]
    if stripped == ["pytest", "tests/test_routes.py"]:
        return "routes", cmd
    if stripped == ["pytest"]:
        return "broad", cmd
    return "other", cmd


def main():
    args = probe.arguments()
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    prompts = {
        (c[0], arm): request(c, arm, tools, system) for c in CASES for arm in HINTS
    }
    plan = {
        "scope": "Synthetic observations and native tools with public default instructions. No command execution, correctness score or savings estimate.",
        "primary": "Count a recognized focused selector on the two local changes and exact requested suite commands on the two controls, separately. Label must equal case.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": probe.schedule(CASES, HINTS),
        "hints": HINTS,
        "runner": sha(Path(__file__)),
        "transport": sha(Path(probe.__file__)),
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, classify, "command")


if __name__ == "__main__":
    main()
