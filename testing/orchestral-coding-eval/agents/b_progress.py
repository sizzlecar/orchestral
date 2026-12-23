"""Report anonymous mechanical B outcomes without scoring incomplete rotations."""

import argparse
import math
import os
from collections import Counter
from pathlib import Path

from exercise_receipts import read
from exercises import save, sha
from score import success_rates

CLIENTS = ("orch", "pi", "opencode")
RATES = ("pass@1", "pass^3", "pass@3")


def failure_reason(row):
    check = row["verification"]
    if check.get("violation"):
        if check["behavior"]:
            raise ValueError("scope rejection marked successful")
        return "scope"
    if not check["behavior"]:
        return "behavior" if row["delivery"] else "behavior_and_delivery"
    return None if row["delivery"] else "delivery"


def local_rates(rows, published):
    if len(rows) != 120:
        raise ValueError("incomplete local stratum")
    names = {r["task"] for r in rows}
    paired, reasons = {}, {}
    for row in rows:
        key = row["task"], row["client"], row["repetition"]
        if (
            key in paired
            or type(row["delivery"]) is not bool
            or type(row["verification"]["behavior"]) is not bool
        ):
            raise ValueError("duplicated or unresolved local evidence")
        reasons[key] = failure_reason(row)
        paired[key] = reasons[key] is None
    if len(names) != 8 or paired.keys() != {
        (name, arm, n) for name in names for arm in CLIENTS for n in range(1, 6)
    }:
        raise ValueError("unbalanced local stratum")
    result = {}
    for arm in CLIENTS:
        scores = [[paired[name, arm, n] for n in range(1, 6)] for name in names]
        passed = sum(map(sum, scores))
        failed = [
            (name, n) for name in names for n in range(1, 6) if not paired[name, arm, n]
        ]
        causes = Counter(reasons[name, arm, n] for name, n in failed)
        joint = Counter(
            reasons[name, arm, n]
            for name, n in failed
            if all(paired[name, peer, n] for peer in CLIENTS if peer != arm)
        )
        if (
            published[arm]["observed"] != 40
            or passed != published[arm]["delivered_and_checked"]
            or causes["scope"] != published[arm]["scope_rejected"]
            or passed + causes["delivery"] != published[arm]["behavior"]
        ):
            raise ValueError("public and private local counts disagree")
        rates = [success_rates(s) for s in scores]
        result[arm] = {
            "successful": passed,
            "tasks_by_success_count": {
                str(n): sum(sum(s) == n for s in scores) for n in range(6)
            },
            "failures": dict(sorted(causes.items())),
            "failed_with_both_peers_passing": dict(sorted(joint.items())),
            **{metric: math.fsum(r[metric] for r in rates) / 8 for metric in RATES},
        }
    return result


def aggregate(local, terminal):
    rows = local["attempts"]
    if local["unresolved"] or {r["task"] for r in rows[:120]} & {
        r["task"] for r in rows[120:]
    }:
        raise ValueError("unresolved or overlapping local strata")
    repair = local_rates(rows[:120], local["outcomes"]["repair"])
    feature = local_rates(rows[120:], local["outcomes"]["feature"])
    metrics = terminal["metrics"]
    pending = metrics["pending_rotations"]
    if (
        type(pending) is not int
        or not 0 <= pending <= 40
        or 3 * pending != terminal["pending_positions"]
    ):
        raise ValueError("unpaired terminal outcomes")
    combined = {}
    for arm in CLIENTS:
        remote = metrics["summary"][arm]
        count = remote["successful"]
        bounds = remote["mechanical_bounds"]
        if (
            remote["attempts"] + pending != 40
            or not 0 <= count <= 40 - pending
            or count != terminal["arms"][arm]["all_tests_and_delivery"]
            or count + pending != remote["maximum_with_pending"]
            or any(
                not 0 <= lo <= hi <= 1 or (pending == 0 and lo != hi)
                for lo, hi in bounds.values()
            )
            or not all(
                math.isclose(rate * 40, c)
                for rate, c in zip(
                    bounds["pass@1"], [count, count + pending], strict=True
                )
            )
        ):
            raise ValueError("inconsistent terminal summary")
        passed = repair[arm]["successful"] + feature[arm]["successful"] + count
        combined[arm] = {
            "observed": 120 - pending,
            "successful": passed,
            "maximum_with_pending": passed + pending,
            "mechanical_bounds": {
                rate: [
                    math.fsum((repair[arm][rate], feature[arm][rate], point)) / 3
                    for point in bounds[rate]
                ]
                for rate in RATES
            },
        }
    return {
        "scope": "Independent checks and delivery only. Equal weight for each of 24 problems. Bounds vary withheld outcomes only. No imputation, confidence intervals or acceptance. No time pooling across hosts.",
        "repair": repair,
        "feature": feature,
        "pending_per_client": pending,
        "combined": combined,
    }


def collect(private, published, terminal):
    local = read(private)
    if {k: v for k, v in local.items() if k != "attempts"} != read(published):
        raise ValueError("wrong local review")
    return {
        "collector": sha(Path(__file__)),
        "local_private": sha(private),
        "local": sha(published),
        "terminal": sha(terminal),
        **aggregate(local, read(terminal)),
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("private", "published", "terminal", "output"):
        parser.add_argument(field, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("choose a fresh output")
    save(args.output, collect(args.private, args.published, args.terminal))
