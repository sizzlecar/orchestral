"""Reconcile first-panel billing identities across archives, including void trials."""

import argparse
import math
import os
from pathlib import Path

from exercise_receipts import read
from exercises import save, sha
from meter import PRICES, quote
from score import read_lines

GLOBS = {
    "A": "jobs/client-*/*/attempt-*/meter/turn-*.jsonl",
    "B_local": "*/meter/turn-*.jsonl",
    "B_terminal": "trial-*/meter.jsonl",
    "D": "*/meter/turn-*.jsonl",
}


def reconcile(sources, model, expected, limits, unresolved, used):
    seen = {}
    copies = 0
    amounts = []
    held = []
    for source in sources:
        unique = set()
        for row in source:
            if "reserved_usd" not in row:
                continue
            key = row["id"]
            if not key or key in unique:
                raise ValueError("duplicate request in one archive")
            unique.add(key)
            if key in seen:
                if seen[key] != row:
                    raise ValueError("conflicting continuation")
                copies += 1
                continue
            seen[key] = row
            if (
                key in used["id"]
                or row["requested_model"] != model
                or tuple(row["rates"]) != PRICES[model]
            ):
                raise ValueError("duplicate local id or different model rates")
            used["id"].add(key)
            if not row.get("provider_request_id") and not row.get("response_id"):
                if not 0 < row["reserved_usd"] < limits["usd_cap"] or any(
                    row.get(k) is not None
                    for k in ("estimated_usd", "usage", "model", "http_status")
                ):
                    raise ValueError("unexpected settlement fields")
                held.append(row["reserved_usd"])
                continue
            for k in ("response_id", "provider_request_id"):
                if not row.get(k) or row[k] in used[k]:
                    raise ValueError("unmatched or reused upstream id")
                used[k].add(row[k])
            usd = quote(model, row["usage"])
            if row["model"] != model or usd is None or usd != row["estimated_usd"]:
                raise ValueError("invalid observed model or price")
            amounts.append(usd)
        if not unique:
            raise ValueError("empty archive")
    cost = round(math.fsum(amounts), 9)
    reserve = round(math.fsum(held), 9)
    exposure = round(cost + reserve, 9)
    count = len(seen)
    if (
        count != expected[0]
        or count > limits["request_cap"]
        or len(held) != unresolved
        or exposure > limits["usd_cap"]
        or not math.isclose(exposure, expected[1], abs_tol=1e-9, rel_tol=0)
    ):
        raise ValueError("different exposure or incomplete panel")
    return {
        "requests": count,
        "upstream_matched": len(amounts),
        "unsettled": len(held),
        "archive_copies": copies,
        "estimated_settled_usd": cost,
        "reserved_usd": reserve,
        "exposure_usd": exposure,
        "estimated_total_usd": None if held else cost,
    }


def collect(roots, directory):
    sources = {}

    def report(name):
        path = directory / f"2026-12-23-{name}.json"
        sources[name] = sha(path)
        return read(path)

    plan = report("stage-freeze")
    a = report("a-panel")
    b = report("b-local-checked")
    observer = report("b-observer")
    t = report("terminal-combined")
    d = report("d-collection")
    if b["original"] != observer["plan"] or [
        a["registration"],
        observer["original"],
        t["original"],
        d["registration"],
    ] != [plan["panels"][k]["plan_sha256"] for k in GLOBS]:
        raise ValueError("wrong registration")
    local = b["exposure_including_voided"]
    ac = a["accounting"]["charged"]
    ledger = d["ledger"]["including_prior_and_voided"]
    totals = {
        "A": (ac["requests"], ac["estimated_usd"]),
        "B_local": (local["requests"], local["estimated_usd"]),
        "B_terminal": (
            t["requests_including_superseded"],
            t["estimated_usd_including_superseded"],
        ),
        "D": (ledger["requests"], ledger["exposure_usd"]),
    }
    used = {k: set() for k in ("id", "provider_request_id", "response_id")}
    panels = {}
    for k, pattern in GLOBS.items():
        streams = [
            (r for f in root.glob(pattern) for r in read_lines(f)) for root in roots[k]
        ]
        panels[k] = reconcile(
            streams,
            plan["model"],
            totals[k],
            plan["panels"][k],
            2 if k == "D" else 0,
            used,
        )
    if not math.isclose(
        panels["D"]["reserved_usd"], d["ledger"]["reserved_unsettled_usd"], abs_tol=1e-9
    ):
        raise ValueError("wrong unresolved charges")
    total = {
        k: round(math.fsum(row[k] for row in panels.values()), 9)
        if k.endswith("_usd")
        else sum(row[k] for row in panels.values())
        for k in panels["A"]
        if k != "estimated_total_usd"
    }
    total["estimated_total_usd"] = None
    return {
        "scope": "First stage only, including voided and replaced trials. Settled costs repriced using the frozen rates. Unsettled reservations are not observed charges. No development calls.",
        "collector": sha(Path(__file__)),
        "inputs": sources,
        "model": plan["model"],
        "rates_per_million_usd": PRICES[plan["model"]],
        "panels": panels,
        "total": total,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("roots", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("choose fresh output")
    roots = {k: list(map(Path, v)) for k, v in read(args.roots).items()}
    save(args.output, collect(roots, Path(__file__).resolve().parents[1] / "reports"))
