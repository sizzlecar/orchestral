"""Observe the retained D10 regression before and after dedicated edits."""

import argparse
import json
import re
from collections import Counter
from pathlib import Path

from action_trace import EDITS, direct_test, executions, load, passing_tests
from exercise_receipts import read
from exercise_stage import match_registration
from exercises import save, sha

TEST = "verify::tests::zero_selected_tests_and_compile_errors_are_not_successful_checks"


def timeline(actions, test=TEST):
    edits = [
        a for a in actions if a.tool in EDITS and a.error is False and a.end is not None
    ]
    if not edits:
        return {"edited": False, "prior_failure": False, "later_pass": False}
    first = min(a.start for a in edits)
    applied = min(a.end for a in edits)
    early = passed = False
    for run in executions(actions):
        if run.end is None or run.interactive or not run.complete_output:
            continue
        out = run.stdout + "\n" + run.stderr
        if (
            run.end < first
            and direct_test(run.command)
            and run.exit_code == 101
            and f"test {test} ... FAILED" in out.splitlines()
            and re.search(
                r"^test result: FAILED\. \d+ passed; [1-9]\d* failed;",
                out,
                re.MULTILINE,
            )
        ):
            early = True
        if run.start <= applied or run.exit_code != 0 or run.tool_error:
            continue
        # Read-only format check on the left of &&. A zero exit requires
        # that the test command on the right actually finished successfully.
        cmd = run.command.removeprefix("cargo fmt --all -- --check && ")
        if direct_test(cmd) and test in passing_tests(out):
            passed = True
    return {"edited": True, "prior_failure": early, "later_pass": passed}


def observe(root, registration, details):
    meta = read(root / "plan.json")
    original = match_registration(meta, registration)
    records = read(details)
    order = [v for v in meta["order"] if v[0] == "D10"]
    if (
        original != records["registration"]
        or [r["order"] for r in records["rows"]] != order
        or len(order) != 15
    ):
        raise ValueError("missing or inconsistent D10 panel")
    counts = {}
    results = []
    for item in records["rows"]:
        entry = item["order"]
        arm = entry[2]
        folder = root / "-".join(map(str, entry))
        if (
            sha(folder / "turn-1/delta.json") != item["delta"]
            or read(folder / "window.json")["order"] != entry
            or read(folder / "meter/manifest.json")["binary"]
            != meta["campaign"]["clients"][arm]
        ):
            raise ValueError("unmatched observation")
        flags = timeline(load(folder, arm, 1))
        row = counts.setdefault(arm, Counter())
        row.update(flags)
        row["passed_independent"] = row["passed_independent"] + int(item["passed"])
        row["passed_retained_but_failed_independent"] += int(
            flags["later_pass"] and not item["passed"]
        )
        results.append({"order": entry, **flags, "independent": item["passed"]})
    return {
        "scope": "Observed named test before the first successful dedicated edit and after at least one edit. Shell writes, final edit order, new tests and claims require review.",
        "registration": original,
        "checks": sha(details),
        "collector": sha(Path(__file__)),
        "counts": counts,
        "rows": results,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "details", "output"):
        parser.add_argument(name, type=Path)
    opt = parser.parse_args()
    result = observe(opt.root, opt.registration, opt.details)
    save(opt.output, result)
    print(json.dumps(result["counts"], indent=2))
