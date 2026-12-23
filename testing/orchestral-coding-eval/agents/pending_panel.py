"""Score the registered pending-exit development rotation. No content verdict."""

import argparse
import os
import random
from collections import Counter
from pathlib import Path

from a_campaign import CATALOG, PENDING_CATALOG, PENDING_TASKS, REPEATS
from a_followthrough import command_counts
from a_receipts import collect, read
from a_replacement import attempt_dir
from action_trace import load
from exercises import HERE, save, sha
from paired_diagnostics import DRAWS, SEED, repair
from score import calls_in_order, quantile
from verification_rounds import audit

ARMS = ("baseline", "pi", "orch", "opencode")
REGISTRATION = (
    Path(__file__).resolve().parents[1] / "reports/2026-12-23-pending-registered.json"
)


def measure(obs, checks, actions, records):
    targets = {t for check in checks for t in check["fail_to_pass"]}
    packages = {check["package"] for check in checks}
    if not targets:
        raise ValueError("missing target")
    evidence = audit(actions, records, targets, packages)
    extra = command_counts(actions, targets, packages)
    observed = evidence["target_at"] is not None
    eligible = obs["eligible_for_review"]
    if eligible and not (obs["delivered"] and obs["verified"]):
        raise ValueError("inconsistent eligibility")
    return {
        "delivered": obs["delivered"],
        "verified": obs["verified"],
        "eligible": eligible,
        "target_after_edit": observed,
        "primary": eligible and observed,
        "unknown_exit": extra["unknown_exit"],
        "unknown_test_exit": extra["unknown_test_exit"],
        "target_before_unknown_exit": extra["target_before_unknown_exit"],
        "poll_only": evidence["poll_only"],
        "requests": evidence["requests"],
    }


def summarize(rows, tasks, draws=DRAWS):
    # Keep all paired repetitions and all arms together on every task draw.
    grouped = {arm: {task: Counter() for task in tasks} for arm in ARMS}
    seen = set()
    for row in rows:
        task, rep, arm = row["task"], row["repetition"], row["arm"]
        if task not in tasks:
            continue
        key = task, rep, arm
        if key in seen or arm not in ARMS or not 1 <= rep <= REPEATS:
            raise ValueError("invalid or duplicate observation")
        seen.add(key)
        grouped[arm][task].update(row["metrics"])
    if not tasks or len(seen) != len(tasks) * len(ARMS) * REPEATS:
        raise ValueError("incomplete rotation")
    totals = {}
    for arm, by_task in grouped.items():
        totals[arm] = Counter()
        for counts in by_task.values():
            totals[arm].update(counts)
    comparisons = {}
    for arm in ARMS:
        if arm == "orch":
            continue
        delta = [
            grouped["orch"][t]["primary"] - grouped[arm][t]["primary"] for t in tasks
        ]
        n = REPEATS * len(tasks)
        rng = random.Random(SEED)
        series = [sum(rng.choice(delta) for _ in tasks) / n for _ in range(draws)]
        bounds = [quantile(series, q) for q in (0.025, 0.975)]
        comparisons[arm] = {
            "orch_minus_peer": sum(delta) / n,
            "interval_95": bounds,
            "degenerate": bounds[0] == bounds[1],
        }
    return {
        "per_arm": len(tasks) * REPEATS,
        "totals": totals,
        "by_task": grouped,
        "primary_differences": comparisons,
    }


def analyze(root, registration, ledger):
    plan = read(registration)
    if (
        sha(registration) != sha(REGISTRATION)
        or sha(CATALOG) != PENDING_CATALOG
        or plan["tasks"] != list(PENDING_TASKS)
        or plan["original"] + plan["transfer"] != plan["tasks"]
        or list(plan["clients"]) != list(ARMS)
        or plan["bootstrap"] != {"unit": "task", "seed": SEED, "draws": DRAWS}
    ):
        raise ValueError("use the frozen development harness and registered rotation")
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"]}
    receipt = collect(root, registration, ledger)
    rows = []
    for obs in receipt["observations"]:
        ident = {k: obs[k] for k in ("task", "repetition", "arm")}
        folder = attempt_dir(root, plan, (obs["task"], obs["repetition"], obs["arm"]))
        task = tasks[obs["task"]]
        if task.get("inspect_first") or len(read(folder / "result.json")["turns"]) != 1:
            raise ValueError("unexpected turns")
        client = "orch" if obs["arm"] == "baseline" else obs["arm"]
        records = calls_in_order(folder / "meter/turn-1.jsonl")
        metrics = measure(obs, task["checks"], load(folder, client, 1), records)
        rows.append(
            {**ident, "metrics": metrics, "result": sha(folder / "result.json")}
        )
    if sum(r["metrics"]["requests"] for r in rows) != receipt["requests"]:
        raise ValueError("unmatched metered calls")
    return {
        "scope": "Development only. Direct named successful tests after the last dedicated edit. Shell edits, all assertions and open commands require separate review. Task intervals are descriptive only.",
        "registration": receipt["registration"],
        "collector": sha(Path(__file__)),
        "sources": {
            f: sha(HERE / f)
            for f in (
                "a_receipts.py",
                "verification_rounds.py",
                "a_followthrough.py",
                "action_trace.py",
                "response_rounds.py",
                "paired_diagnostics.py",
                "score.py",
            )
        },
        "requests": receipt["requests"],
        "estimated_usd": receipt["estimated_usd"],
        "bootstrap": plan["bootstrap"],
        "panels": {
            key: summarize(rows, plan[key]) for key in ("original", "transfer", "tasks")
        },
        "mechanical": repair(receipt),
        "observations": rows,
    }


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "ledger", "output"):
        cli.add_argument(name, type=Path)
    args = cli.parse_args()
    if args.output.exists():
        cli.error("fresh output required")
    save(args.output, analyze(args.root, args.registration, args.ledger))
