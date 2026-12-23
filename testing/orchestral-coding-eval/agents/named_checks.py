"""Gate a single prompt change on scoped verification. Do not dispatch proposals."""

import hashlib
import json
from collections import Counter
from pathlib import Path

import poll_choice as probe
import scope_choice as prior
from exercises import sha
from selector_choice import MATCHES

ARMS = ("base", "named")
ORIGINAL = "Wait for dependencies and verify after edits."
CANDIDATE = (
    "Wait for dependencies and verify after edits as instructed. "
    "When the scope is yours to choose and you have seen the relevant tests "
    "for a local change, run their module or test file first. "
    "Broaden coverage for shared behavior, missing tests or uncertain impact."
)
# New full-file observations with two relevant examples and an unrelated suite.
# Expected commands are not included in the observations.
FRESH = {
    "bounds": (
        "Make negative line offsets count from zero. Run the relevant tests and report the result.",
        "src/bounds.rs",
        "n as usize",
        "n.max(0) as usize",
        "cat Cargo.toml src/lib.rs src/bounds.rs",
        """[package]
name = "layout"
version = "0.1.0"
edition = "2021"
mod bounds;
mod renderer;
pub fn offset(n: i32) -> usize { n as usize }
#[cfg(test)]
mod tests {
    use super::offset;
    #[test]
    fn before_start() { assert_eq!(offset(-1), 0); }
    #[test]
    fn forward() { assert_eq!(offset(20), 20); }
}
""",
        (
            "cargo test bounds",
            "cargo test bounds::",
            "cargo test bounds::tests",
            "cargo test bounds::tests::",
        ),
    ),
    "labels": (
        "修复名称去重时忽略首尾空白的问题。运行相关测试并汇报结果。",
        "lib/labels.py",
        "return sorted(set(values))",
        "return sorted({v.strip() for v in values})",
        "ls tests && cat lib/labels.py tests/test_labels.py",
        """test_export.py
test_labels.py
test_notifications.py
def unique(values):
    return sorted(set(values))
from lib.labels import unique

def test_padded_inputs():
    assert unique(["  a", "a"]) == ["a"]

def test_stable_order():
    assert unique(["b","a"]) == ["a","b"]
""",
        ("pytest tests/test_labels.py", "pytest -k labels"),
    ),
}
CASES = (*prior.CASES, *((k, "fresh") for k in FRESH))
EXPECTED = {**MATCHES, **{k: [k] for k in FRESH}}


def request(case, arm, tools, system):
    if arm not in ARMS or system.count(ORIGINAL) != 1:
        raise ValueError("unrecognized arm or stock prompt")
    if arm == "named":
        system = system.replace(ORIGINAL, CANDIDATE)
    name = case[0]
    if name not in FRESH:
        return prior.request(case, "original", tools, system)
    goal, path, before, after, command, text, _ = FRESH[name]
    inputs = [{"role": "system", "content": system}, {"role": "user", "content": goal}]
    for tool, args, result in (
        (
            "exec_command",
            {"cmd": command},
            {"stdout": text, "stderr": "", "exit_code": 0},
        ),
        (
            "file_edit",
            {"path": path, "old_text": before, "new_text": after},
            {"changed_files": 1, "changes": [{"path": path, "operation": "update"}]},
        ),
    ):
        inputs.extend(
            [
                {
                    "type": "function_call",
                    "call_id": "call_" + tool,
                    "name": tool,
                    "arguments": probe.wire(args).decode(),
                },
                {
                    "type": "function_call_output",
                    "call_id": "call_" + tool,
                    "output": probe.wire(result).decode(),
                },
            ]
        )
    return {"model": probe.MODEL, "tools": tools, "input": inputs, "stream": False}


def classify(data, name):
    label, n = prior.classify(data)
    if (
        name not in FRESH
        or label != "other"
        or n != 1
        or data.get("status") != "completed"
    ):
        return label, n
    (call,) = [v for v in data["output"] if v["type"] == "function_call"]
    if call["name"] != "exec_command":
        return label, n
    try:
        args = json.loads(call["arguments"])
    except (KeyError, TypeError, ValueError):
        return label, n
    if not isinstance(args, dict) or not isinstance(args.get("cmd"), str):
        return label, n
    # Only admit an enumerated command and the same argument constraints as
    # existing cases. Do not try to interpret arbitrary shell text.
    words = args["cmd"]
    if words not in commands(name):
        return label, n
    if (
        set(args)
        - {"cmd", "workdir", "tty", "wait_mode", "yield_time_ms", "max_output_tokens"}
        or args.get("workdir", ".") not in (".", "/workspace", "/workspace/")
        or args.get("tty", False) is not False
        or args.get("wait_mode", "completion") not in ("completion", "output")
        or any(
            type(args.get(k, 1)) is not int or args.get(k, 1) < 1
            for k in ("yield_time_ms", "max_output_tokens")
        )
    ):
        return label, n
    return name, n


def commands(name):
    basic = FRESH[name][-1]
    if name == "bounds":
        return {
            x.replace("cargo test", prefix, 1) + suffix
            for x in basic
            for prefix in (
                "cargo test",
                "cargo test -p layout",
                "cargo test --lib",
                "cargo test -p layout --lib",
            )
            for suffix in ("", " -q")
        }
    return {
        prefix + x + suffix
        for x in basic
        for prefix in ("", "python -m ", "python3 -m ")
        for suffix in ("", " -q")
    }


def gates(rows):
    if [[r["case"], r["repetition"], r["arm"]] for r in rows] != probe.schedule(
        CASES, ARMS
    ):
        raise ValueError("incomplete or reordered proposals")
    counts = Counter(
        (r["case"], r["arm"]) for r in rows if r["choice"] in EXPECTED[r["case"]]
    )
    result = {}
    for group, minimum, delta in (
        ("local", 16, 4),
        ("consumers", 9, 0),
        ("required", 10, 0),
        ("stop", 10, 0),
        ("fresh", 8, 0),
    ):
        keys = [k for k, g in CASES if g == group]
        base, named = [sum(counts[k, a] for k in keys) for a in ARMS]
        allowed_loss = int(group == "local")
        met = named >= max(minimum, base + delta) and all(
            counts[k, "named"] >= max(4, counts[k, "base"] - allowed_loss) for k in keys
        )
        result[group] = {
            "base": base,
            "named": named,
            "total": 5 * len(keys),
            "met": met,
        }
    return result


def main():
    opts = probe.arguments()
    tools, system = probe.schemas(
        opts.settings, opts.config, system_digest=prior.SYSTEM
    )
    prompts = {(c[0], a): request(c, a, tools, system) for c in CASES for a in ARMS}
    order = probe.schedule(CASES, ARMS)
    plan = {
        "scope": "Synthetic next decision after an edit. No execution, cost gain or task grade. Only the default system instruction varies.",
        "change": CANDIDATE,
        "primary": "Original local cases >=16/20, increase >=4, no individual loss above one. All cases individually >=4/5.",
        "guards": "Consumers >=9/10. Required and stop each 10/10. Two new local cases >=8/10. No decline on any individual control or new case.",
        "groups": dict(CASES),
        "expected": EXPECTED,
        "order": order,
        "transfer_commands": {k: sorted(commands(k)) for k in FRESH},
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "binary": json.loads(opts.settings.read_text())["identities"]["orch"]["sha256"],
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(req)).hexdigest()
            for (k, a), req in prompts.items()
        },
        "sources": {
            p.name: sha(p)
            for p in map(
                Path,
                (
                    __file__,
                    probe.__file__,
                    prior.__file__,
                    Path(__file__).with_name("selector_choice.py"),
                ),
            )
        },
    }
    decisions = iter(order)
    probe.execute(
        opts,
        plan,
        prompts,
        lambda data: classify(data, next(decisions)[0]),
        "proposed_actions",
    )
    if opts.live:
        trials = json.loads((opts.output / "report.json").read_text())["trials"]
        probe.save(opts.output / "gates.json", gates(trials))


if __name__ == "__main__":
    main()
