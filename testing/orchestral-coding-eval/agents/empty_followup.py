"""Offline analysis of real failed test selections and subsequent user delivery."""

import argparse
import re
from collections import Counter
from dataclasses import replace
from pathlib import Path

from a_receipts import validate_checks
from a_replacement import attempt_dir
from action_trace import EDITS, direct_test, executions, load, passing_tests
from exercise_receipts import read
from exercises import HERE, save, sha
from native_evidence import final_text
from response_rounds import matched, selected_tasks
from score import calls_in_order, collect, measured

PANEL = HERE.parent / "reports/2026-12-23-a-panel.json"
INCIDENT = PANEL.with_name("2026-12-23-space-a.json")
CATALOG = HERE.parent / "tasks.json"
EMPTY = re.compile(
    r"test result: ok\. 0 passed; 0 failed; 0 ignored; 0 measured; \d+ filtered out; finished in \d+\.\d+s"
)


def clean(c):
    return (
        c.end is not None
        and c.start <= c.end
        and c.exit_code == 0
        and not c.tool_error
        and not c.interactive
        and c.complete_output
        and direct_test(c.command)
    )


def empty_count(c):
    if not clean(c):
        return 0
    total = 0
    for text in (c.stdout, c.stderr):
        lines = iter(line.strip() for line in text.splitlines() if line.strip())
        for line in lines:
            if line == "running 0 tests":
                if not EMPTY.fullmatch(next(lines, "")):
                    return 0
                total += 1
            elif line.startswith(("running ", "test ")):
                return 0
    return total


def followup(commands, last_edit, targets):
    empty = [(cmd, n) for cmd in commands if (n := empty_count(cmd))]
    if not empty:
        return None
    first = min(cmd.end for cmd, _ in empty)
    observed = set()
    corrected = None
    for cmd in sorted((c for c in commands if clean(c)), key=lambda c: c.end):
        if last_edit is None or cmd.start <= max(first, last_edit):
            continue
        observed.update(passing_tests(cmd.stdout))
        if targets and targets <= observed:
            corrected = cmd.end
            break
    return {
        "empty": [
            {"start": c.start, "end": c.end, "suites": n, "command": c.command}
            for c, n in empty
        ],
        "last_edit": last_edit,
        "target_pass": corrected,
        "batches_to_target": corrected - first if corrected else None,
    }


def audit(root):
    plan = read(root / "plan.json")
    panel = read(PANEL)
    assert sha(root / "plan.json") == panel["registration"]
    assert sha(INCIDENT) == panel["amendment"] and sha(CATALOG) == plan["catalog"]
    tasks = selected_tasks(
        root, plan, panel["registration"], len(plan["tasks"]), INCIDENT
    )
    assert len(tasks) == len(set(tasks)) == 19
    specs = {t["id"]: t for t in read(CATALOG)["tasks"]}
    arms = collect(root / "jobs")["attempts"]
    assert set(arms) == {"orch", "pi", "opencode"}
    rows = []
    coverage = {}
    for arm, results in arms.items():
        selected = [r for r in results if r["task"] in tasks]
        assert len(selected) == len(tasks) * 5
        assert {(r["task"], r["repetition"]) for r in selected} == {
            (name, n) for name in tasks for n in range(1, 6)
        }
        tally = Counter(attempts=len(selected))
        for result in selected:
            name, rep = result["task"], result["repetition"]
            folder = attempt_dir(root, plan, (name, rep, arm))
            raw = read(folder / "result.json")
            assert (
                measured(result)
                and result["usage"]["versions"] == panel["model_versions"]
            )
            assert (raw["task"], raw["repetition"], raw["status"]) == (
                name,
                rep,
                result["status"],
            )
            assert (
                read(folder / "meter/manifest.json")["binary"] == plan["clients"][arm]
            )
            check = raw["verification"]
            assert (
                bool(
                    check
                    and validate_checks(specs[name], check, folder / "verification")
                )
                == result["patch"]
            )
            targets = {n for c in specs[name]["checks"] for n in c["fail_to_pass"]}
            turn = len(raw["turns"])
            assert turn == 1 + int(specs[name]["inspect_first"])
            path = folder / f"meter/turn-{turn}.jsonl"
            records = calls_in_order(path)
            batches = list(matched(records, load(folder, arm, turn)))
            timeline = [
                replace(a, start=i, end=i)
                for i, (_, _, batch) in enumerate(batches, 1)
                for a in batch
            ]
            last = max((a.end for a in timeline if a.tool in EDITS), default=None)
            commands = executions(timeline)
            tally["clean_test_commands"] += sum(map(clean, commands))
            trace = followup(commands, last, targets)
            if not trace:
                continue
            output = folder / f"turn-{turn}/stdout.txt"
            text = final_text(arm, output.read_text())
            tally["empty_commands"] += len(trace["empty"])
            tally["affected"] += 1
            tally["corrected"] += int(trace["target_pass"] is not None)
            tally["delivered"] += int(result["delivered"])
            assert bool(text) == result["delivered"]
            rows.append(
                {
                    "arm": arm,
                    "task": name,
                    "repetition": rep,
                    **trace,
                    "requests": len(batches),
                    "request_cap": records[-1].get("rejected") == "request cap",
                    "patch": result["patch"],
                    "delivered": result["delivered"],
                    "result": sha(folder / "result.json"),
                    "meter": sha(path),
                    "output": sha(output),
                }
            )
        coverage[arm] = dict(tally)
    return {
        "scope": "Historical A final turns only. Exclude the complete compiler-incident task. Count fully observed direct Cargo tests, not arbitrary shell pipelines. Selected on observed empty output. No task credit or causal inference.",
        "source": plan["base"],
        "plan": panel["registration"],
        "panel": sha(PANEL),
        "driver": sha(Path(__file__)),
        "excluded": read(INCIDENT)["order"][0][0],
        "model": panel["model_versions"],
        "coverage": coverage,
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    save(args.output, audit(args.root))
