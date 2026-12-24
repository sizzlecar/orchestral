"""Task-paired diagnostics. Do not infer content acceptance from delivery or patch tests."""

import argparse
import json
import math
import random
import statistics
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from score import paired, quantile, success_rates

SEED = 20261223
DRAWS = 10_000


@dataclass(frozen=True)
class Task:
    name: str
    stratum: str
    source: str
    repository: str
    host: str


def groups(tasks):
    """Keep variants of a source together. Never split one across strata."""
    strata = defaultdict(lambda: defaultdict(list))
    locations = {}
    names = set()
    for t in sorted(tasks, key=lambda t: t.name):
        if t.name in names or not all(
            (t.name, t.source, t.repository, t.host, t.stratum)
        ):
            raise ValueError("missing or duplicate task metadata")
        names.add(t.name)
        location = (t.stratum, t.host)
        if locations.setdefault((t.repository, t.source), location) != location:
            raise ValueError("source crosses sampling strata or machines")
        strata[t.stratum][t.repository, t.source].append(t)
    if not names:
        raise ValueError("empty panel")
    return [list(s.values()) for s in strata.values()]


def samples(strata, rng):
    """Sample original problems within each stratum, retaining all clients and repeats."""
    for clusters in strata:
        for _ in clusters:
            yield from rng.choice(clusters)


def check(tasks, arms):
    expected = {(t.name, rep) for t in tasks for rep in range(1, 6)}
    if not {"orch", "pi", "opencode"} <= set(arms):
        raise ValueError("missing comparison arm")
    for rows in arms.values():
        if set(rows) != expected:
            raise ValueError("five complete repetitions per client and task required")
        for r in rows.values():
            usage = r["usage"]
            if (
                type(r["automated"]) is not bool
                or type(r["timeout"]) is not bool
                or type(r["ms"]) is not int
                or r["ms"] <= 0
                or not math.isfinite(r["fraction"])
                or r["fraction"] <= 0
                or (r["automated"] and (r["timeout"] or r["fraction"] > 1))
                or usage["issues"]
                or type(usage["usd"]) not in (int, float)
                or not math.isfinite(usage["usd"])
                or usage["usd"] < 0
                or type(usage["uncached"]) is not int
                or usage["uncached"] < 0
            ):
                raise ValueError("missing or invalid measurement")


def task_stats(name, rows):
    attempts = [rows[name, rep] for rep in range(1, 6)]
    outcomes = [r["automated"] for r in attempts]
    return {
        "successes": sum(outcomes),
        **success_rates(outcomes),
        "half": sum(r["automated"] and r["fraction"] <= 0.5 for r in attempts) / 5,
        **{k: sum(r["usage"][k] for r in attempts) for k in ("usd", "uncached")},
    }


def ratio(numerator, denominator):
    if numerator is None or not denominator:
        return None
    return numerator / denominator


def estimates(selected, data, common):
    """Recompute per-success ratios from all incurred costs on every draw."""
    ours, peer = ([by_task[t.name] for t in selected] for by_task in data)
    n = len(selected)
    result = {
        k: sum(a[k] - b[k] for a, b in zip(ours, peer, strict=True)) / n
        for k in ("pass@1", "pass^3", "pass@3", "half")
    }
    a, b = (sum(r["successes"] for r in arm) for arm in (ours, peer))
    for k in ("usd", "uncached"):
        result[k] = ratio(
            ratio(sum(r[k] for r in ours), a),
            ratio(sum(r[k] for r in peer), b),
        )
    for host, pairs in common.items():
        points = [pair for t in selected if t.host == host for pair in pairs[t.name]]
        for q in (0.50, 0.95):
            result[f"{host}/p{int(100 * q)}"] = ratio(
                quantile([x for x, _ in points], q),
                quantile([y for _, y in points], q),
            )
    return result


def comparison(tasks, strata, arms, stats, peer, draws, *, seed=SEED):
    first, second = arms["orch"], arms[peer]
    data = stats["orch"], stats[peer]
    latency = {}
    common = {}
    for host in sorted({t.host for t in tasks}):
        pairs = common[host] = {}
        for t in tasks:
            if t.host == host:
                keys = [(t.name, i) for i in range(1, 6)]
                pairs[t.name] = [
                    (first[k]["ms"], second[k]["ms"])
                    for k in keys
                    if first[k]["automated"] and second[k]["automated"]
                ]
        a, b = (
            {k: v for k, v in arm.items() if k[0] in pairs} for arm in (first, second)
        )
        latency[host] = paired(a, b, set(a))
    diff = {
        t.name: (data[0][t.name]["successes"] - data[1][t.name]["successes"]) / 5
        for t in tasks
    }
    point = estimates(tasks, data, common)
    # Start from the same seed for both comparisons. Each includes precisely
    # the same source draws, even when one of the cost ratios is undefined.
    rng = random.Random(seed)
    values = defaultdict(list)
    for _ in range(draws):
        for key, value in estimates(list(samples(strata, rng)), data, common).items():
            values[key].append(value)
    metrics = {}
    for key, v in point.items():
        series = values[key]
        missing = series.count(None)
        bounds = (
            None
            if missing or v is None
            else [quantile(series, q) for q in (0.025, 0.975)]
        )
        metrics[key] = {
            "point": v,
            "interval_95": bounds,
            "undefined_draws": missing,
            "degenerate": bounds is not None and math.isclose(*bounds, abs_tol=1e-12),
        }
    removed = {}
    for repo in sorted({t.repository for t in tasks}):
        remaining = [t for t in tasks if t.repository != repo]
        removed[repo] = estimates(remaining, data, common) if remaining else None
    return {
        "task_pass@1_difference": diff,
        "sd": statistics.stdev(diff.values()) if len(diff) > 1 else None,
        "wins": sum(d > 0 for d in diff.values()),
        "ties": sum(d == 0 for d in diff.values()),
        "losses": sum(d < 0 for d in diff.values()),
        "latency": latency,
        "metrics": metrics,
        "excluding_repository": removed,
    }


def analyze(tasks, arms, *, draws=DRAWS, seed=SEED):
    tasks = sorted(tasks, key=lambda t: t.name)
    strata = groups(tasks)
    check(tasks, arms)
    if type(draws) is not int or draws < 1:
        raise ValueError("no draws")
    stats = {
        k: {t.name: task_stats(t.name, rows) for t in tasks} for k, rows in arms.items()
    }
    summary = {}
    for arm, cases in stats.items():
        summary[arm] = {
            "tasks": cases,
            "distribution": [
                sum(t["successes"] == c for t in cases.values()) for c in range(6)
            ],
            "largest_pass_at_three_gaps": sorted(
                cases,
                key=lambda name: (cases[name]["pass@1"] - cases[name]["pass@3"], name),
            )[:5],
        }
    return {
        "scope": "Mechanical outcomes only. No content or release verdict. Success metrics are Orch minus peer, costs and latency are Orch divided by peer.",
        "bootstrap": {
            "unit": "source within stratum",
            "seed": seed,
            "draws": draws,
            "sources": sum(map(len, strata)),
        },
        "arms": summary,
        "comparisons": {
            k: comparison(tasks, strata, arms, stats, k, draws, seed=seed)
            for k in arms
            if k != "orch"
        },
    }


def repair(receipt):
    """Bridge a complete, reconciled a_receipts.py report to development statistics."""
    report = receipt["mechanical"]
    if not report["measurement_complete"]:
        raise ValueError("incomplete measurement")
    rows = {}
    for arm, attempts in report["attempts"].items():
        rows[arm] = {(r["task"], r["repetition"]): r for r in attempts}
        if len(rows[arm]) != len(attempts):
            raise ValueError("duplicate measurement")
    seen = set()
    for r in receipt["observations"]:
        k = r["task"], r["repetition"]
        key = r["arm"], k
        if (
            key in seen
            or rows[r["arm"]][k]["automated"] is not r["eligible_for_review"]
        ):
            raise ValueError("disagreement with mechanical observations")
        seen.add(key)
    if len(seen) != receipt["recorded"] or len(seen) != sum(map(len, rows.values())):
        raise ValueError("missing observations")
    tasks = [
        Task(name, "repair", name, "orchestral", "local")
        for name in sorted({k[0] for k in rows["orch"]})
    ]
    return {"registration": receipt["registration"], **analyze(tasks, rows)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path)
    print(
        json.dumps(
            repair(json.loads(parser.parse_args().receipt.read_text())),
            indent=2,
            allow_nan=False,
        )
    )
