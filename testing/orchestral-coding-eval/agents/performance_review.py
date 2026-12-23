"""Recompute D11/D12 performance gates from the individual paired timings."""

import argparse
import json
import math
import statistics
from collections import defaultdict
from pathlib import Path

import practice_checks
from exercise_receipts import read
from exercises import save, sha
from practice_diagnostics import panel


def measured(row):
    pairs = row["baseline_candidate_ns"]
    if (
        type(row["size"]) is not int
        or row["size"] not in (40, 10000)
        or not isinstance(pairs, list)
        or len(pairs) != 9
        or any(
            not isinstance(pair, list)
            or len(pair) != 2
            or any(
                type(n) not in (int, float) or not math.isfinite(n) or n <= 0
                for n in pair
            )
            for pair in pairs
        )
    ):
        raise ValueError("need nine positive timing pairs at the registered size")
    ratio = statistics.median(new / old for old, new in pairs)
    delta = statistics.median(new - old for old, new in pairs)
    faster = sum(new < old for old, new in pairs)
    if row["median_ratio"] != ratio:
        raise ValueError("different median")
    return {
        "size": row["size"],
        "median_ratio": ratio,
        "median_delta_ns": delta,
        "faster": faster,
        "passed": (ratio <= 1.2 or delta <= 5000)
        if row["size"] == 40
        else (ratio <= 0.8 and faster >= 8),
    }


def timings(name, lines, success):
    if name not in ("D11", "D12"):
        raise ValueError("not a performance task")
    records = [measured(json.loads(line)) for line in lines if line.startswith("{")]
    sizes = [r["size"] for r in records]
    if sizes != [40, 10000][: len(sizes)]:
        raise ValueError("changed sample sizes or order")
    marker = name + " behavioral probe passed"
    complete = len(records) == 2 and all(r["passed"] for r in records)
    if success:
        if not complete or len(lines) != 3 or lines[-1] != marker:
            raise ValueError("unconfirmed performance pass")
    elif complete or marker in lines:
        raise ValueError("inconsistent negative verdict")
    return records


def check(root, registration, probes, name):
    summary = panel(root, registration, probes, name)
    rows = []
    by_client = defaultdict(list)
    for row in read(probes / "observations.json"):
        key = "-".join(map(str, row["order"]))
        log = probes / key / "behavior.log"
        if sha(log) != row["log"]:
            raise ValueError("changed timing log")
        timed = timings(
            name, log.read_text().splitlines(), row["observation"]["behavior"]
        )
        rows.append(
            {
                "order": row["order"],
                "result": row["result"],
                "timing_log": row["log"],
                "delivered": row["delivered"],
                "behavior": row["observation"]["behavior"],
                "timings": timed,
            }
        )
        by_client[row["order"][2]].append(timed)
    for arm, outcomes in by_client.items():
        stats = summary["arms"][arm]
        if len(outcomes) != 5:
            raise ValueError("missing repetitions")
        for position, size in enumerate([40, 10000]):
            ratios = [
                r[position]["median_ratio"] for r in outcomes if len(r) > position
            ]
            stats[f"size_{size}"] = {
                "observed": len(ratios),
                "median_ratio": statistics.median(ratios) if len(ratios) == 5 else None,
            }
    return {
        **summary,
        "scope": "Independent workload behavior and performance only. CLI and workload timing are separate. Manual cache, space, reproducibility and answer review pending.",
        "collector": sha(Path(__file__)),
        "sandbox": sha(Path(practice_checks.__file__)),
        "attempts": rows,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "probes", "output"):
        cli.add_argument(key, type=Path)
    cli.add_argument("name", choices=("D11", "D12"))
    opts = vars(cli.parse_args())
    out = opts.pop("output")
    save(out, check(**opts))
