"""Sensitivity of a public A prefix to grouping tasks that share failing tests."""

import argparse
import hashlib
import json
from pathlib import Path

import paired_diagnostics as paired
from a_campaign import CATALOG
from command_costs import stage
from exercises import save, sha
from response_rounds import read
from score import collect, measured


def sources(tasks):
    """Join overlapping F2P sets transitively, never using the observed scores."""
    groups = []
    names = set()
    for task in tasks:
        name = task["id"]
        checks = {
            (c["package"], c["target"], test)
            for c in task["checks"]
            for test in c["fail_to_pass"]
        }
        if (
            name in names
            or not name
            or not checks
            or not all(all(key) for key in checks)
        ):
            raise ValueError("missing or duplicate A task or failing test")
        names.add(name)
        linked = {name}
        rest = []
        for known, members in groups:
            if not known.isdisjoint(checks):
                linked.update(members)
                checks.update(known)
            else:
                rest.append((known, members))
        groups = rest + [(checks, linked)]
    return sorted(sorted(members) for _, members in groups)


def select(rows, names):
    sample = {}
    for row in rows:
        if row["task"] not in names:
            continue
        key = row["task"], row["repetition"]
        if key in sample or not measured(row):
            raise ValueError("duplicate or unmeasured attempt")
        sample[key] = row
    return sample


def receipts(folder, arm, keys):
    """Bind the reported turn durations and outcomes to each original receipt."""
    report = read(folder / "report.json")
    if report["agent"]["name"] != arm:
        raise ValueError("different client")
    selected = []
    pending = set(keys)
    for attempt in report["attempts"]:
        task, rep = key = attempt["task"], attempt["repetition"]
        if key not in keys:
            continue
        raw = folder / task / f"attempt-{rep}" / "result.json"
        if key not in pending or read(raw) != attempt:
            raise ValueError("duplicate or changed receipt")
        pending.remove(key)
        selected.append((task, rep, sha(raw)))
    if pending:
        raise ValueError("missing receipt")
    return hashlib.sha256(json.dumps(sorted(selected)).encode()).hexdigest()


def contrast(groups, arms, planned, *, draws=paired.DRAWS):
    source = {name: g[0] for g in groups for name in g}
    if not 0 < len(source) <= planned or sum(map(len, groups)) != len(source):
        raise ValueError("invalid source partition")
    tasks = sorted(source)

    def compute(cluster):
        cases = [
            paired.Task(name, "repair", cluster[name], "orchestral", "local")
            for name in tasks
        ]
        return paired.analyze(cases, arms, draws=draws)

    baseline = compute({k: k for k in tasks})
    grouped = compute(source)
    peers = {}
    for peer, comparison in grouped["comparisons"].items():
        metrics = comparison["metrics"]
        independent = baseline["comparisons"][peer]["metrics"]
        if any(v["point"] != independent[k]["point"] for k, v in metrics.items()):
            raise ValueError("grouping changed a point estimate")
        latency = comparison["latency"]["local"]
        # A prefix cannot define its own coverage target. These are sample
        # sizes for diagnostics, not release gates on adjudicated successes.
        coverage = latency["covered_tasks"] * 3 >= planned * 2
        peers[peer] = {
            "common": latency["common"],
            "covered_tasks": latency["covered_tasks"],
            "sample_size_only": {
                label: coverage and latency["common"] >= n
                for label, n in (("p50", 40), ("p95", 100))
            },
            "wins_ties_losses": [comparison[k] for k in ("wins", "ties", "losses")],
            "metrics": {
                k: {
                    **v,
                    "by_task_95": independent[k]["interval_95"],
                    "by_task_undefined": independent[k]["undefined_draws"],
                }
                for k, v in metrics.items()
            },
        }
    return {"bootstrap": grouped["bootstrap"], "peers": peers}


def inspect(root, registration, count):
    plan = read(registration)
    catalog = read(CATALOG)["tasks"]
    tasks = plan["tasks"]
    if (
        sha(CATALOG) != plan["catalog"]
        or read(root / "plan.json") != plan
        or sorted(tasks) != sorted(t["id"] for t in catalog)
        or not 0 < count <= len(tasks)
        or set(plan["clients"]) != {"orch", "pi", "opencode"}
    ):
        raise ValueError("inconsistent plan or A catalog")
    # Reconcile the independent checks, usage and native tool receipts first.
    costs = stage(root, registration, None, count)
    checkpoint = costs["checkpoint"]
    names = set(tasks[:count])
    report = collect(root / "jobs")
    if report["versions"] != [plan["model"]] or sorted(names) != checkpoint["tasks"]:
        raise ValueError("unexpected model or selected tasks")
    arms = {k: select(report["attempts"][k], names) for k in plan["clients"]}
    hashes = {
        arm: receipts(root / "jobs" / f"client-{i}", arm, arms[arm])
        for i, arm in enumerate(plan["clients"])
    }
    # Bind the selected rows again in case a longer rotation is still active.
    for arm, rows in arms.items():
        ref = checkpoint["arms"][arm]
        if (
            sum(r["automated"] for r in rows.values()) != ref["normal_and_verified"]
            or round(sum(r["usage"]["usd"] for r in rows.values()), 9) != ref["usd_all"]
            or sum(r["usage"]["uncached"] for r in rows.values()) != ref["uncached"]
        ):
            raise ValueError("changed observations")
    groups = sources([t for t in catalog if t["id"] in names])
    result = contrast(groups, arms, len(tasks))
    return {
        "scope": "Public A mechanical outcomes only, no rescheduled attempts. Shared failing checks are a sensitivity grouping, not proof of independent sources. Intervals descriptive only. Success metrics are differences, other amounts are ratios relative to each peer.",
        "registration": sha(registration),
        "catalog": sha(CATALOG),
        "planned": len(tasks),
        "per_arm": count * 5,
        "groups": groups,
        "receipts": hashes,
        "collectors": {
            p.name: sha(p)
            for p in (
                Path(__file__),
                Path(paired.__file__),
                Path(__file__).with_name("command_costs.py"),
                Path(__file__).with_name("score.py"),
            )
        },
        **result,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "output"):
        parser.add_argument(key, type=Path)
    parser.add_argument("count", type=int)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("new output required")
    save(args.output, inspect(args.root, args.registration, args.count))
