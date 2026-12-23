"""Evidence for public fault diagnosis, from executed tools in model request order."""

import argparse
import re
from collections import Counter
from dataclasses import replace
from pathlib import Path

from action_trace import EDITS, direct_test, executions, load, passing_tests
from d_packets import bound_rows
from diagnosis_original import TEST as ARCHIVE
from exercise_receipts import delivered, read
from exercises import HERE, practice, save, sha
from last_step_panel import EXHAUSTED
from preservation_evidence import TEST as SELECTION
from public_replay import schedule
from response_rounds import matched
from score import calls_in_order
from selection_context import returned_text

TARGETS = {"D09": ARCHIVE, "D10": SELECTION}
FAILED = re.compile(r"test result: FAILED\. (\d+) passed; (\d+) failed; .*")
NAMED = re.compile(r"test (.+) \.\.\. (ok|FAILED)")


def failed(output, target):
    """Match a single failed assertion and reconcile the counts in its own suite."""
    tests = []
    for line in output.splitlines():
        if line.startswith("running "):
            tests.clear()
        elif match := NAMED.fullmatch(line):
            tests.append(match.groups())
        elif line.startswith("test result:"):
            report = FAILED.fullmatch(line)
            if (
                report
                and tests.count((target, "FAILED")) == 1
                and tuple(int(x) for x in report.groups())
                == tuple(sum(v == s for _, v in tests) for s in ("ok", "FAILED"))
            ):
                return True
            tests.clear()
    return False


def trace(actions, rows, target):
    # Commands co-issued with edits cannot be evidence for deciding to edit.
    ordered = [
        replace(action, start=i, end=i)
        for i, (_, _, batch) in enumerate(matched(rows, actions), 1)
        for action in batch
    ]
    edits = [a.start for a in ordered if a.tool in EDITS and a.error is False]
    if not edits:
        raise ValueError("missing edit boundary in the retained sample")
    first, last = min(edits), max(edits)
    red = []
    green = []
    for cmd in executions(ordered):
        if cmd.interactive or cmd.end is None or not cmd.complete_output:
            continue
        text = cmd.stdout + "\n" + cmd.stderr
        if direct_test(cmd.command) and cmd.exit_code == 101 and failed(text, target):
            red.append(cmd.end)
        if (
            cmd.start > last
            and cmd.exit_code == 0
            and not cmd.tool_error
            and direct_test(cmd.command.removeprefix("cargo fmt --all -- --check && "))
            and target in passing_tests(text)
        ):
            green.append(cmd.end)
    needle = "fn " + target.split("::")[-1] + "("
    return {
        "edit_steps": sorted(set(edits)),
        "failed_at": sorted(set(red)),
        "passed_after_last_at": sorted(set(green)),
        "declaration_in_read_before_edit": any(
            needle in returned_text(a) for a in ordered if a.start < first
        ),
        "failure_before_first_edit": any(r < first for r in red),
        "failure_between_edits": any(first < r < last for r in red),
        "pass_after_last_edit": bool(green),
    }


def analyze(root, registration, continuation, collection):
    catalog = bound_rows(collection, registration, continuation)
    campaign = read(root / "plan.json")["campaign"]
    rows, counts = [], {}
    for name, test in TARGETS.items():
        task = practice.TASKS[name]
        (fault,) = task["edits"]
        counts[name] = {}
        for order, folder, result in schedule(root, registration, continuation, name):
            arm = order[2]
            receipt = catalog.pop(tuple(order))
            logs = folder / "turn-1"
            meter = folder / "meter/turn-1.jsonl"
            calls = calls_in_order(meter)
            (turn,) = result["turns"]
            if (
                receipt["result"] != sha(folder / "result.json")
                or receipt["window"] != sha(folder / "window.json")
                or receipt["delivered"] is not delivered(folder, task, result)
                or read(folder / "meter/manifest.json")["binary"]
                != campaign["clients"][arm]
                or receipt["requests"] != sum("reserved_usd" in r for r in calls)
            ):
                raise ValueError("mismatched retained evidence")
            unexecuted = 0
            if EXHAUSTED in (logs / "stderr.txt").read_text().splitlines():
                if (
                    arm != "orch"
                    or receipt["delivered"]
                    or len(calls) != 32
                    or turn["exit_code"] != 1
                    or turn["timed_out"]
                    or turn["output_limit"]
                    or calls[-1]["status"] != "completed"
                    or not calls[-1]["calls"]
                    or calls[-1]["delivered"]
                    or (logs / "stdout.txt").stat().st_size
                ):
                    raise ValueError("inconsistent last-step failure")
                unexecuted = len(calls.pop()["calls"])
            data = trace(load(folder, arm, 1), calls, test)
            delta = logs / "delta.json"
            changed = fault[0] in read(delta)
            data.update(changed_seeded_file=changed, delivered=receipt["delivered"])
            summary = counts[name].setdefault(arm, Counter())
            summary.update({k: int(v) for k, v in data.items() if type(v) is bool})
            summary["attempts"] += 1
            rows.append(
                {
                    "order": order,
                    "unexecuted_proposals": unexecuted,
                    "result": receipt["result"],
                    "meter": sha(meter),
                    "delta": sha(delta),
                    "native_output": sha(logs / "stdout.txt"),
                    **data,
                }
            )
    if len(rows) != 30 or any(
        len(c) != 3 or any(v["attempts"] != 5 for v in c.values())
        for c in counts.values()
    ):
        raise ValueError("incomplete public diagnosis sample")
    return {
        "scope": "Direct Cargo tests with complete output and named original assertions. Order uses model batches. Dedicated edits include test edits and exclude shell changes. Declarations in reads or stdout may include expanded archived results. Changing the seeded file does not imply correctness. No score or causal inference.",
        "collection": sha(collection),
        "targets": TARGETS,
        "sources": {
            n: sha(HERE / n)
            for n in (
                "diagnosis_timeline.py",
                "action_trace.py",
                "response_rounds.py",
                "selection_context.py",
                "public_replay.py",
                "d_packets.py",
                "last_step_panel.py",
            )
        },
        "counts": counts,
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "continuation", "collection", "output"):
        parser.add_argument(key, type=Path)
    args = vars(parser.parse_args())
    dest = args.pop("output")
    if dest.exists():
        parser.error("fresh output required")
    save(dest, analyze(**args))
