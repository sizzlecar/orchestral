"""Publish paired development diagnostics from a complete, independently replayed audit."""

import argparse
import json
import random
from collections import Counter
from pathlib import Path

from a_replacement import attempt_dir
from action_trace import load
from exercises import save, sha
from repair_costs import decompose
from response_rounds import matched
from score import calls_in_order, quantile
from verify_windows import (
    EXTRA,
    GROUPS,
    OLD,
    PRIOR,
    assign_groups,
    measure,
    read,
    windows,
)
from wait_origins import trace


def differences(tasks, counts, client, bootstrap):
    rng = random.Random(bootstrap["seed"])
    # Draw whole tasks so all four clients and five repetitions stay together.
    draws = [rng.choices(tasks, k=len(tasks)) for _ in range(bootstrap["draws"])]

    def points(names, key):
        return (
            100
            * sum(counts[t]["orch"][key] - counts[t][client][key] for t in names)
            / (len(names) * 5)
        )

    result = {}
    for key in ("eligible", "direct"):
        sample = [points(draw, key) for draw in draws]
        result[key] = [
            points(tasks, key),
            quantile(sample, 0.025),
            quantile(sample, 0.975),
        ]
    return result


def timing(rows, client, phase):
    paired = []
    for (task, rep, arm), r in rows.items():
        if arm != "orch":
            continue
        peer = rows[task, rep, client]
        if (
            r["eligible"]
            and peer["eligible"]
            and r["window"] == peer["window"] == phase
        ):
            paired.append((task, r["ms"], peer["ms"]))
    return {
        "pairs": len(paired),
        "tasks": len({p[0] for p in paired}),
        "p50_ms_orch_peer": [quantile([p[i] for p in paired], 0.5) for i in (1, 2)],
    }


def usage(rows):
    totals = Counter()
    for row in rows:
        totals.update(row["usage"]["observed"])
    cost = sum(row["usage"]["usd"] for row in rows)
    n = sum(r["eligible"] for r in rows)
    return {
        **totals,
        "estimated_usd": round(cost, 10),
        "usd_per_eligible": round(cost / n, 10) if n else None,
    }


def diagnostics(arm, rows, phases, plan):
    samples = []
    counts = Counter()
    for row in rows:
        task, n, client = row["order"]
        if client != arm:
            continue
        d = attempt_dir(phases[row["window"]], plan, (task, n, client))
        log = d / "meter/turn-1.jsonl"
        if sha(log) != row["meter"] or sha(d / "turn-1/stdout.txt") != row["stdout"]:
            raise ValueError("changed client evidence")
        calls = calls_in_order(log)
        samples.append(({"usage": row["usage"], "automated": row["eligible"]}, calls))
        if arm in ("orch", "baseline"):
            counts.update(trace(matched(calls, load(d, "orch", 1))))
    detail = decompose(samples, plan["model"])["phases"]
    result = {"by_first_edit_proposal": detail}
    if counts:
        result["orch_empty_waits"] = {
            k: counts[k]
            for k in (
                "poll_requests",
                "poll_calls",
                "one_second_launch_calls",
                "immediately_after_launch",
                "received_exit",
            )
        }
    return result


def publish(prior, meter, extra, final, audit):
    plan, incident = read(OLD), read(PRIOR)
    data = measure(prior, meter, extra, final)
    if json.loads(json.dumps(data)) != read(audit):
        raise ValueError("audit mismatch")
    phases = {"original": prior, "supplement": extra, "groups": final}
    groups = read(GROUPS)
    keys = assign_groups(windows(plan, incident, read(EXTRA)), groups)
    tasks = plan["tasks"]
    clients = list(plan["clients"])
    rows = {}
    fields = ("eligible", "direct", "both", "red_then_direct")
    counts = {t: {a: Counter() for a in clients} for t in tasks}
    for r in data["rows"]:
        k = tuple(r["order"])
        t, _, a = k
        if k in rows or keys[k] != r["window"]:
            raise ValueError("incorrect audit position")
        path = attempt_dir(phases[r["window"]], plan, k) / "result.json"
        (turn,) = read(path)["turns"]
        if sha(path) != r["result"]:
            raise ValueError("changed timings")
        rows[k] = {**r, "ms": turn["elapsed_ms"]}
        counts[t][a].update({f: r[f] for f in fields})
    if set(rows) != {(t, n, a) for t in tasks for n in range(1, 6) for a in clients}:
        raise ValueError("incomplete rotation")
    settled = (
        incident["settled_estimated_usd"] + data["supplement_usd"] + data["groups_usd"]
    )
    peers = [c for c in clients if c != "orch"]
    return {
        "scope": "Development only. Mechanical checks before review. No release credit or pooled timing. Estimated usage includes failures. Discarded attempts are only included in accounting.",
        "source": sha(Path(__file__)),
        "audit": sha(audit),
        **{
            k: data[k]
            for k in (
                "driver",
                "previous",
                "registration",
                "supplement_ledger",
                "groups_plan",
                "groups_exit",
                "groups_ledger",
                "planned",
                "observed",
                "versions",
                "totals",
            )
        },
        "accounting": {
            "original_requests": incident["requests_recorded"],
            "unsettled_requests": incident["requests_recorded"]
            - incident["settled_requests"]
            + groups["unsettled"],
            "supplement_requests": groups["requests"],
            "groups_requests": sum(
                r["usage"]["observed"]["requests"]
                for r in rows.values()
                if r["window"] == "groups"
            ),
            "original_settled_usd": round(incident["settled_estimated_usd"], 10),
            "supplement_settled_usd": round(data["supplement_usd"], 10),
            "groups_settled_usd": round(data["groups_usd"], 10),
            "settled_usd": round(settled, 10),
            "discarded_settled_usd": round(
                settled - sum(r["usage"]["usd"] for r in rows.values()), 10
            ),
            "reserved_unsettled_usd": round(
                incident["reserved_unsettled_usd"] + groups["held_usd"], 10
            ),
            "total_usd": data["total_usd"],
        },
        "usage": {a: usage([r for k, r in rows.items() if k[2] == a]) for a in clients},
        "diagnostic": {a: diagnostics(a, data["rows"], phases, plan) for a in clients},
        "task_columns": fields,
        "by_task": {
            t: {a: [counts[t][a][f] for f in fields] for a in clients} for t in tasks
        },
        "missing_eligible": [k for k, r in rows.items() if not r["eligible"]],
        "missing_direct": [k for k, r in rows.items() if not r["direct"]],
        "candidate_minus_peer_pp_and_95pct": {
            a: differences(tasks, counts, a, plan["bootstrap"]) for a in peers
        },
        "same_window_pairs": {
            p: {a: timing(rows, a, p) for a in peers} for p in phases
        },
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for key in ("prior", "meter", "extra", "final", "audit", "output"):
        cli.add_argument(key, type=Path)
    args = cli.parse_args()
    if args.output.exists():
        cli.error("use a new output path")
    save(
        args.output, publish(args.prior, args.meter, args.extra, args.final, args.audit)
    )
