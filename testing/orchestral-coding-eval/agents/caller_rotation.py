"""Reconcile all three recorded caller rotations, including the local candidate binary."""

import json
import re
import sys
from dataclasses import replace
from pathlib import Path

from action_trace import EDITS, direct_test, executions, load, passing_tests
from caller_comparison import CATALOG, HERE, calls_in_order, check, compare, read, sha
from response_rounds import matched

REGISTRATION = "554ff258faf0c3bd8e988b9aa0bc44878e3394b0a71a7764fcc961906f04f3c9"


def reported_times(command):
    """Keep Cargo and Rust test clocks separate, without assuming a serial sum."""
    text = command.stdout + "\n" + command.stderr
    return {
        "cargo_build_s": re.findall(
            r"^ *Finished `test` profile [^\n]+ target\(s\) in (\d+\.\d+)s$",
            text,
            re.MULTILINE,
        ),
        "rust_test_s": re.findall(
            r"^test result: ok\. \d+ passed; 0 failed; [^\n]+; finished in (\d+\.\d+)s$",
            text,
            re.MULTILINE,
        ),
    }


def timeline(actions, records, target):
    """Use the start batch for freshness, not an outstanding command's exit."""
    steps = [
        replace(a, start=n, end=n)
        for n, (_, _, batch) in enumerate(matched(records, actions), 1)
        for a in batch
    ]
    edits = [a.start for a in steps if a.tool in EDITS]
    last = max(edits, default=None)
    observed = []
    for cmd in executions(steps):
        if (
            not direct_test(cmd.command)
            or cmd.interactive
            or not cmd.complete_output
            or cmd.tool_error
            or cmd.end is None
            or cmd.exit_code != 0
        ):
            continue
        names = passing_tests(cmd.stdout)
        if names:
            observed.append(
                {
                    "start": cmd.start,
                    "end": cmd.end,
                    "distinct_passing_names": len(names),
                    **reported_times(cmd),
                    "target": target in names,
                    "after_last_edit": last is not None and cmd.start > last,
                }
            )
    return {"edit_batches": edits, "passed_test_commands": observed}


def verify(archives, results, package):
    # The prior pair has its own frozen registrations in caller_comparison.
    if len(archives) != 3 or len(results) != 3:
        raise ValueError("expected three rotations")
    first = results[0]["plan"]
    order = first["order"]
    rows = []
    for run in results:
        plan = run["plan"]
        if (
            plan["order"] != order
            or [row["arm"] for row in run["rows"]] != order
            or any(
                plan[k] != first[k]
                for k in (
                    "suite",
                    "base",
                    "runner",
                    "native",
                    "limits",
                    "effort",
                    "model",
                    "client_cargo_sha256",
                    "route",
                )
            )
            or any(
                plan["clients"][k] != first["clients"][k] for k in ("pi", "opencode")
            )
        ):
            raise ValueError("changed panel or order")
        order = order[1:] + order[:1]
        rows.extend(run["rows"])
    last = results[-1]["plan"]
    if (
        last["candidate"] != package["revision"]
        or last["clients"]["orch"]["sha256"] != package["executable_sha256"]
        or last["earlier"] != results[1]["registration"]
        or len({r["prompt"] for r in rows}) != 1
    ):
        raise ValueError("different build, parent or prompt")
    meters = [
        root / "jobs" / f"client-{i}" / result["plan"]["task"] / "attempt-1/meter"
        for root, result in zip(archives, results, strict=True)
        for i in range(3)
    ]
    for name in ("manifest.json", "turn-1.session"):
        sessions = [read(m / name)["session"] for m in meters]
        if not all(sessions) or len(set(sessions)) != len(rows):
            raise ValueError("missing or repeated session")
    charges = [
        r
        for m in meters
        for r in calls_in_order(m / "turn-1.jsonl")
        if "reserved_usd" in r
    ]
    for key in ("provider_request_id", "response_id", "id"):
        ids = [r[key] for r in charges]
        if (
            not all(ids)
            or len(set(ids)) != len(ids)
            or len(ids) != sum(x["requests"] for x in results)
        ):
            raise ValueError("duplicate or incomplete charge")
    (task,) = [t for t in read(CATALOG)["tasks"] if t["id"] == last["task"]]
    (target,) = task["checks"][0]["fail_to_pass"]
    observations = []
    for meter, row in zip(meters, rows, strict=True):
        steps = timeline(
            load(meter.parent, row["arm"], 1),
            calls_in_order(meter / "turn-1.jsonl"),
            target,
        )
        if any(
            c["target"] and c["after_last_edit"] for c in steps["passed_test_commands"]
        ) != bool(row["observed_checks"].get("target")):
            raise ValueError("inconsistent target evidence")
        observations.append({"arm": row["arm"], "meter": row["meter"], **steps})
    return observations


def review(archives):
    reports = HERE.parent / "reports"
    history = compare(*archives[:2])
    old = reports / "2026-12-26-caller-comparison.json"
    if history != read(old):
        raise ValueError("recorded results drifted")
    new = check(archives[2], REGISTRATION)
    package = reports / "2026-12-26-terminal-candidate.json"
    timeline_rows = verify(
        archives, [history["previous"], history["candidate"], new], read(package)
    )
    return {
        "scope": "One known A repair, one attempt per client per rotation. Builds vary. No stage or stable speed credit. Direct cargo test commands only. Shell writes need manual review.",
        "reviewer": sha(Path(__file__)),
        "previous_pair": sha(old),
        "package": sha(package),
        "observations_in_run_order": timeline_rows,
        "candidate": new,
    }


if __name__ == "__main__":
    print(json.dumps(review([Path(p).resolve() for p in sys.argv[1:]]), indent=2))
