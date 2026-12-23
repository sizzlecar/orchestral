"""Independently replay the final captured changes of the registered local B panel."""

import argparse
import json
import os
import subprocess
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path

import holdout_checks
from exercise_receipts import collect, read
from exercises import HOLDOUT, holdout, plan, sha

# Grader from the registered driver revision 015b87d.
GRADER = "a58b3d57ea385cd26681b2dd1008268c4b8bc4ea0702007dcdfc2d09f512ca2f"


def replay(root, folder, task, row):
    name, rep, client = row["task"], row["repetition"], row["client"]
    attempt = root / f"{name}-{rep}-{client}"
    path = attempt / "result.json"
    result = read(path)
    n = len(result["turns"])
    if (
        sha(path) != row["result_digest"]
        or (result["task"], result["client"]) != (name, client)
        or not 1 <= n <= len(task["turns"])
        or (row["delivered_within_limits"] and n != len(task["turns"]))
    ):
        raise ValueError("attempt differs from reconciled receipt")
    turn = attempt / f"turn-{n}"
    delta = turn / "delta.json"
    digest = sha(delta)
    try:
        # Never consume a pre-existing behavior.json. Each delta is cumulative.
        evidence = holdout_checks.grade(folder, task, turn)
    except (OSError, ValueError, subprocess.SubprocessError, ET.ParseError) as exc:
        # Unsupported overlays and grader problems require separate investigation.
        # Exception messages can contain private paths and test identifiers.
        evidence = {"behavior": None, "unresolved": type(exc).__name__}
    if sha(delta) != digest or sha(path) != row["result_digest"]:
        raise ValueError("attempt changed during replay")
    if "unresolved" not in evidence and type(evidence["behavior"]) is not bool:
        raise ValueError("missing behavior verdict")
    return {
        "task": name,
        "repetition": rep,
        "client": client,
        "result_sha256": row["result_digest"],
        "turn": n,
        "delta_sha256": digest,
        "delivery": row["delivered_within_limits"],
        "verification": evidence,
    }


def batch(root, folder, registered):
    if sha(Path(holdout_checks.__file__)) != GRADER:
        raise ValueError("changed independent grader")
    cases = holdout(folder)
    receipt = collect(root, folder, registered)
    expected = plan([cases[f"B{i:02d}"] for i in range(1, 17)], 5)
    rows = receipt["attempts"]
    if (
        not receipt["metering_complete"]
        or receipt["registration"] != sha(registered)
        or [(r["task"], r["repetition"], r["client"]) for r in rows] != expected
    ):
        raise ValueError("a fully reconciled local B campaign is required")
    attempts = [replay(root, folder, cases[r["task"]], r) for r in rows]
    counts = Counter(r["verification"]["behavior"] for r in attempts)
    return {
        "scope": "Independent behavior and delivery only. User constraints, safety and verification claims require review.",
        "registration": receipt["registration"],
        "plan_digest": receipt["plan_digest"],
        "holdout": HOLDOUT,
        "grader": GRADER,
        "recorded": len(attempts),
        "behavior_passed": counts[True],
        "behavior_failed": counts[False],
        "unresolved": counts[None],
        "behavior_passed_delivery_failed": sum(
            r["verification"]["behavior"] is True and not r["delivery"]
            for r in attempts
        ),
        "attempts": attempts,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("campaign", "holdout", "registered", "private_output"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    if args.private_output.exists():
        parser.error("choose a fresh private output path")
    report = batch(args.campaign.resolve(), args.holdout.resolve(), args.registered)
    with args.private_output.open("x") as stream:
        print(json.dumps(report, indent=2, allow_nan=False), file=stream)
    report.pop("attempts")
    print(json.dumps(report, indent=2))
    if report["unresolved"]:
        raise SystemExit("unresolved independent checks")
