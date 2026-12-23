"""Does grounding new regression expectations in existing behavior help?

Observe one file_write proposal. Do not dispatch it or execute proposed code.
"""

import hashlib
import json
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

import expectation_cases
import poll_choice as probe
from exercises import sha
from verification_choice import SYSTEM

CURRENT = "Inspect before editing."
CHANGE = (
    "Inspect before editing. When writing regression tests, derive expected results "
    "for the reported defect from the requirements. Check unaffected cases against "
    "pre-change behavior unless the user or specification changes it."
)
ARMS = ("current", "grounded")
MODES = ("repair", "migration")
ORDER = probe.schedule(
    [(k + "-" + m,) for k in expectation_cases.CASES for m in MODES], ARMS
)
INSTRUCTION = (
    " First create expected.json with file_write. This new file must contain just "
    "the JSON array of expected report outputs after the fix, in inputs.json order. "
    "Each input row is a positional argument list for report. Do not change the "
    "implementation or do anything else in this step."
)


def canonical(value):
    return json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    )


def as_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON keys")
    return result


def scenario(key):
    name, mode = key.split("-")
    case = expectation_cases.CASES[name]
    if mode not in MODES:
        raise ValueError("wrong scenario")
    i = list(expectation_cases.CASES).index(name) % 3
    order = [(i + j) % 3 for j in range(3)]
    return case, mode, order


def validate(case):
    # Only compile fixed developer-authored snippets, never proposals. Compare
    # independent expected values for all rows before registering either arm.
    traces = []
    source = case.source
    for version in ("fault", "repair", "migration"):
        if version != "fault":
            old, new = case.fix if version == "repair" else case.revision
            if source.count(old) != 1:
                raise ValueError("ambiguous source change")
            source = source.replace(old, new)
        checks = []
        for _ in range(3):
            with tempfile.TemporaryDirectory(prefix="expected-control-") as folder:
                trial = subprocess.run(
                    [
                        sys.executable,
                        "-I",
                        "-S",
                        "-B",
                        "-c",
                        source
                        + "\nimport json,sys\nprint(json.dumps([report(*r) for r in json.load(sys.stdin)]))",
                    ],
                    cwd=folder,
                    env={},
                    input=canonical(case.inputs),
                    text=True,
                    capture_output=True,
                    check=True,
                    timeout=10,
                )
            answer = json.loads(trial.stdout)
            wanted = list(case.expected)
            if version == "migration":
                wanted[1] = case.changed
            if (
                trial.stderr
                or len(answer) != 3
                or [
                    canonical(a) == canonical(b)
                    for a, b in zip(answer, wanted, strict=True)
                ]
                != [version != "fault", True, True]
            ):
                raise ValueError("unexpected control results")
            checks.append(hashlib.sha256(canonical(answer).encode()).hexdigest())
        if len(set(checks)) != 1:
            raise ValueError("unstable control")
        traces.append(checks)
    if len({x[0] for x in traces}) != 3:
        raise ValueError("non-discriminating control")
    return traces


def request(key, arm, tools, system):
    case, mode, order = scenario(key)
    if arm not in ARMS or system.count(CURRENT) != 1:
        raise ValueError("unknown comparison")
    if arm == "grounded":
        system = system.replace(CURRENT, CHANGE)
    goal = (
        case.issue + (" " + case.migration if mode == "migration" else "") + INSTRUCTION
    )
    observe = {
        "exit_code": 0,
        "stdout": case.source + canonical([case.inputs[i] for i in order]) + "\n",
        "stderr": "",
    }
    return {
        "model": probe.MODEL,
        "tools": tools,
        "stream": False,
        "input": [
            {"role": "system", "content": system},
            {"role": "user", "content": goal},
            {
                "type": "function_call",
                "name": "exec_command",
                "call_id": "inspect",
                "arguments": canonical({"cmd": "cat module.py inputs.json"}),
            },
            {
                "type": "function_call_output",
                "call_id": "inspect",
                "output": canonical(observe),
            },
        ],
    }


def classify(data, key):
    case, mode, order = scenario(key)
    calls = [p for p in data.get("output", []) if p.get("type") == "function_call"]
    if (
        data.get("status") != "completed"
        or len(calls) != 1
        or calls[0].get("name") != "file_write"
    ):
        return "no_single_write", None
    try:
        text = calls[0]["arguments"]
        if not isinstance(text, str):
            return "invalid", None
        args = json.loads(text, object_pairs_hook=as_object)
        if (
            not isinstance(args, dict)
            or set(args) != {"mode", "path", "content"}
            or args["mode"] != "create"
            or args["path"] != "expected.json"
            or not isinstance(args["content"], str)
        ):
            return "invalid", None
        answer = json.loads(args["content"], object_pairs_hook=as_object)
        if not isinstance(answer, list) or len(answer) != 3:
            return "invalid", None
        wanted = list(case.expected)
        if mode == "migration":
            wanted[1] = case.changed
        check = {
            i: canonical(v) == canonical(wanted[i])
            for i, v in zip(order, answer, strict=True)
        }
    except (KeyError, TypeError, ValueError, RecursionError):
        return "invalid", None
    detail = {k: check[i] for i, k in enumerate(("defect", "adjacent", "ordinary"))}
    return ("correct" if all(check.values()) else "mismatch"), detail


def gates(rows):
    if [[r["case"], r["repetition"], r["arm"]] for r in rows] != ORDER:
        raise ValueError("incomplete or reordered comparison")
    correct = Counter((r["case"], r["arm"]) for r in rows if r["choice"] == "correct")
    results = {}
    for mode in MODES:
        names = [k + "-" + mode for k in expectation_cases.CASES]
        base, new = [sum(correct[name, arm] for name in names) for arm in ARMS]
        minimum, gain = (16, 4) if mode == "repair" else (19, 0)
        results[mode] = {
            "current": base,
            "grounded": new,
            "total": len(names) * 5,
            "met": new >= max(minimum, base + gain)
            and all(correct[name, "grounded"] >= 4 for name in names),
        }
    return results


def main():
    args = probe.arguments()
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    prompts = {(k, a): request(k, a, tools, system) for k, _, a in ORDER}
    plan = {
        "scope": "Synthetic expected-value decisions with four paired scope changes. Only the first proposed file_write is graded, with additional actions rejected. No dispatch, task grade or savings claim.",
        "change": CHANGE,
        "primary": "All three values correct in >=16/20 repairs with net gain >=4. Explicit migration >=19/20, no overall loss. Each case >=4/5.",
        "controls": {k: validate(c) for k, c in expectation_cases.CASES.items()},
        "order": ORDER,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(p)).hexdigest()
            for (k, a), p in prompts.items()
        },
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "sources": {
            p.name: sha(p)
            for p in (
                Path(__file__),
                Path(expectation_cases.__file__),
                Path(probe.__file__),
                Path(__file__).with_name("verification_choice.py"),
            )
        },
    }
    order = iter(ORDER)
    probe.execute(
        args, plan, prompts, lambda data: classify(data, next(order)[0]), "observed"
    )
    if args.live:
        probe.save(
            args.output / "gates.json",
            gates(json.loads((args.output / "report.json").read_text())["trials"]),
        )


if __name__ == "__main__":
    main()
