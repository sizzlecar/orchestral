"""Reprice reconciled native repairs by provider charge and observed proposal boundary."""

import argparse
import json
import math
from collections import Counter, defaultdict
from pathlib import Path

from a_receipts import collect, read
from action_trace import EDITS
from meter import PRICES, quote
from score import calls_in_order, turn_paths

COMPONENTS = ("ordinary", "cached", "cache_write", "output")


def partition(requests, model):
    """Classify input by the preceding response, without assuming the tool executed."""
    phases = defaultdict(Counter)
    tokens = Counter()
    proposed_edit = False
    for request in requests:
        if "reserved_usd" not in request:
            continue
        u = request["usage"]
        cost = quote(model, u)
        if cost is None or not math.isclose(
            cost, request["estimated_usd"], abs_tol=1e-12
        ):
            raise ValueError("invalid request cost")
        details = u["input_tokens_details"]
        cached = details["cached_tokens"]
        written = details.get("cache_write_tokens", 0)
        fresh = u["input_tokens"] - cached
        tokens.update(
            ordinary=fresh - written,
            cached=cached,
            cache_write=written,
            output=u["output_tokens"],
        )
        phase = (
            "after_first_edit_proposal"
            if proposed_edit
            else "through_first_edit_proposal"
        )
        phases[phase].update(requests=1, uncached=fresh, usd=cost)
        proposed_edit |= bool(EDITS.intersection(request["calls"]))
    if not proposed_edit:
        phases["no_edit_proposal"] = phases.pop("through_first_edit_proposal")
    return tokens, phases


def decompose(rows, model):
    tokens = Counter()
    phases = defaultdict(Counter)
    success = 0
    for row, requests in rows:
        quantities, buckets = partition(requests, model)
        obs = row["usage"]["observed"]
        if (
            sum(b["requests"] for b in buckets.values()) != obs["requests"]
            or quantities["ordinary"] + quantities["cache_write"] != obs["uncached"]
            or any(quantities[k] != obs.get(k, 0) for k in COMPONENTS[1:])
        ):
            raise ValueError("billed tokens differ from receipts")
        tokens.update(quantities)
        for k, bucket in buckets.items():
            phases[k].update(bucket)
        success += row["automated"]
    charges = {
        k: tokens[k] * rate / 1_000_000
        for k, rate in zip(COMPONENTS, PRICES[model], strict=True)
    }
    total = sum(charges.values())
    if not math.isclose(total, sum(r["usage"]["usd"] for r, _ in rows), abs_tol=1e-10):
        raise ValueError("campaign charges do not match")
    return {
        "attempts": len(rows),
        "eligible": success,
        "tokens": dict(tokens),
        "usd": round(total, 10),
        "usd_per_eligible_by_component": {
            k: round(v / success, 12) for k, v in charges.items()
        }
        if success
        else None,
        "phases": {k: {**b, "usd": round(b["usd"], 10)} for k, b in phases.items()},
    }


def analyze(root, registered, ledger):
    report = collect(root, registered, ledger)
    plan = read(registered)
    model = plan["model"]
    arms = {}
    for arm, attempts in report["mechanical"]["attempts"].items():
        directory = root / "jobs" / f"client-{list(plan['clients']).index(arm)}"
        by_task = defaultdict(list)
        for row in attempts:
            folder = directory / row["task"] / f"attempt-{row['repetition']}"
            paths = sorted(
                turn_paths(folder), key=lambda p: int(p.stem.removeprefix("turn-"))
            )
            requests = [r for path in paths for r in calls_in_order(path)]
            by_task[row["task"]].append((row, requests))
        arms[arm] = {
            "total": decompose(
                [row for task in by_task.values() for row in task], model
            ),
            "by_task": {k: decompose(v, model) for k, v in by_task.items()},
        }
    return {
        "scope": "Estimated charges including failures per mechanically eligible delivery. First dedicated edit proposal includes that response. Shell edits, actual execution and verification require separate inspection.",
        "registration": report["registration"],
        "model": model,
        "usd_per_million": dict(zip(COMPONENTS, PRICES[model], strict=True)),
        "arms": arms,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registered", "ledger"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    print(
        json.dumps(
            analyze(args.root, args.registered, args.ledger), indent=2, allow_nan=False
        )
    )
