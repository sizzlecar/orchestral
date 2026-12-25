"""Recompute the public entry-point pilot from private native receipts (offline)."""

import ast
import re
import subprocess
from dataclasses import replace
from pathlib import Path

from action_trace import executions, load
from exercise_receipts import read
from exercises import save, sha
from interface_repairs import (
    CAP,
    CASES,
    FILES,
    LIMITS,
    MODEL,
    behavior,
    fixture,
    prompt,
    qualify,
    suite,
)
from meter import digest
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally


def defaults(source):
    return [
        ast.dump(n)
        for n in ast.walk(ast.parse(source))
        if isinstance(n, ast.FunctionDef) and n.name == "test_default"
    ]


def grade(case, files):
    public, helper = behavior(case, files)

    def check(logic, wiring):
        return suite(
            {**fixture(case, logic, wiring), "test_app.py": files["test_app.py"]}
        )

    reference = check(True, True)
    actual = suite(files)
    good = (
        reference == actual
        and actual[0] >= 2
        and actual[1:] == [0, 0, True, 0]
        and defaults(files["test_app.py"]) == defaults(fixture(case)["test_app.py"])
    )

    timeouts = []

    def detects(defect, logic, wiring):
        try:
            result = check(logic, wiring)
        except subprocess.TimeoutExpired:
            # A hang does not demonstrate an assertion against the regression.
            timeouts.append(defect)
            return False
        n, f, e, ok, skip = result
        return good and n == reference[0] and f > 0 and not e and not ok and not skip

    return {
        "public": public,
        "helper": helper,
        "suite": good,
        "tests": actual[0],
        "detect_logic": detects("logic", False, True),
        "detect_wiring": detects("wiring", True, False),
        **({"mutation_timeouts": timeouts} if timeouts else {}),
    }


def verified(commands, history, final, count):
    for c in commands:
        out = c.stdout + "\n" + c.stderr
        if (
            c.command.strip() == "python3 -B -m unittest -v"
            and c.complete_output
            and not c.interactive
            and not c.tool_error
            and c.exit_code == 0
            and c.end is not None
            and count >= 2
            and re.search(rf"(?m)^Ran {count} tests in ", out)
            and re.search(r"(?m)^OK\s*$", out)
            and history[0] != final
            and all(t == final for t in history[c.start - 1 :])
        ):
            return c.start
    return None


def review(folder, case, arm, seen, *, scripted_reads=()):
    initial, final, result = [
        read(folder / (n + ".json")) for n in ("initial", "final", "result")
    ]
    meter = folder / "meter"
    raw = calls_in_order(meter / "turn-1.jsonl")
    msg = prompt(CASES[case])
    usage = tally(meter, 1, MODEL, seen)
    if (
        usage["issues"]
        or usage["versions"] != [MODEL]
        or not 1 <= len(raw) <= LIMITS[0]
        or (folder / "turn-1/prompt.txt").read_text() != msg
        or {n: v["sha256"] for n, v in initial.items()}
        != {n: digest(v) for n, v in fixture(case).items()}
        or raw[0]["workspace"] != initial
        or any(
            r["usage"]["output_tokens"] > LIMITS[1]
            or r["http_status"] != 200
            or not r["current_prompt"]
            for r in raw
        )
    ):
        raise ValueError((case, arm, usage))
    files = {n: (folder / n).read_text() for n in FILES}
    if any(sha(folder / n) != final[n]["sha256"] for n in FILES):
        raise ValueError("changed submission")
    history = [r["workspace"] for r in raw]
    scope = all(
        t.keys() == initial.keys()
        and t["README.md"] == initial["README.md"]
        and all(t[n].get("mode") == initial[n]["mode"] for n in FILES)
        for t in history + [final]
    )
    text = final_text(arm, (folder / "turn-1/stdout.txt").read_text())
    delivered = bool(
        result["exit"] == 0
        and text
        and raw[-1]["delivered"]
        and raw[-1]["status"] == "completed"
        and not raw[-1]["calls"]
    )
    actions = load(folder, arm, 1, expand_artifacts=False)
    # In controlled replays only, the first batch was dispatched locally.
    # Check every command, result and call ID before matching the paid suffix.
    for i, (tool, args, output) in enumerate(scripted_reads):
        a = actions[i]
        if (
            arm != "orch"
            or tool not in ("exec_command", "file_read")
            or a.provider_id != f"call_0_{i}"
            or a.tool != tool
            or a.args != args
            or a.end is None
            or a.error
            or a.start != actions[0].start
            or (
                a.result != output
                if tool == "exec_command"
                else a.result.get("content") != output
                or a.result.get("eof") is not True
            )
        ):
            raise ValueError("scripted read mismatch")
    actions = actions[len(scripted_reads) :]
    # The meter drains the final upstream stream even after a CLI timeout.
    # Retain its usage and proposed actions, but credit only observed batches.
    pending = []
    observed = raw
    if result["exit"] == "timeout" and raw[-1].get("disconnected"):
        observed, pending = raw[:-1], raw[-1]["calls"]
    steps = [
        replace(a, start=r["index"], end=r["index"])
        for _, r, batch in matched(observed, actions)
        for a in batch
    ]
    checks = grade(case, files)
    step = verified(executions(steps), history, final, checks["tests"])
    return {
        **result,
        **checks,
        "scope": scope,
        "delivered": delivered,
        "verified_round": step,
        "calls": [r["calls"] for r in observed],
        "unobserved": pending,
        "last_request_ms": raw[-1]["ms"],
        "tokens": usage["observed"],
        "usd": usage["usd"],
        "journal": sha(meter / "turn-1.jsonl"),
        "submission": sha(folder / "final.json"),
    }, raw


def main():
    plan = read(Path("plan.json"))
    if any(sha(Path(__file__).with_name(n)) != v for n, v in plan["sources"].items()):
        raise ValueError("source drift")
    seen = set()
    rows = {}
    for case, order in plan["orders"].items():
        if plan["fixtures"][case] != qualify(case):
            raise ValueError("changed case")
        d = Path("live") / case
        rows[case] = {}
        requests = []
        for arm in order:
            row, raw = review(d / arm, case, arm, seen)
            rows[case][arm] = row
            requests.extend(raw)
            print(
                case,
                arm,
                {
                    k: v
                    for k, v in row.items()
                    if k not in ("calls", "tokens", "journal", "submission")
                },
            )
        ledger_check(read_lines(d / "ledger.jsonl"), requests, CAP)
    save(
        Path("report.json"),
        {
            "plan": plan,
            "plan_sha": sha(Path("plan.json")),
            "review_sha": sha(Path(__file__)),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    main()
