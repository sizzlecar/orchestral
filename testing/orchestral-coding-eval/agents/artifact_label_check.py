"""Audit the registered locator experiment. Reconstruct costs before testing gates."""

import argparse
import random
from collections import Counter
from pathlib import Path

from a_receipts import read
from artifact_label import ARMS, CASES, RANGES
from exercises import HERE, save, sha
from meter import quote
from native_evidence import ledger_check
from score import read_lines


def gates(trials):
    counts = {a: {c[0]: Counter() for c in CASES} for a in ARMS}
    for t in trials:
        arm = t["arm"]
        row = counts[arm][t["case"]]
        row.update(
            n=1,
            usd=t["usd"],
            input=t["input"],
            output=t["output"],
            cached=t["cached"],
            short=int(bool(t["selection"] and t["selection"]["display"])),
        )
        row[t["choice"]] += 1
    if any(row["n"] != 5 for group in counts.values() for row in group.values()):
        raise ValueError("incomplete arm")
    names = list(counts["full"])
    total = {k: sum(rows.values(), Counter()) for k, rows in counts.items()}
    guards = {
        "case_floor": all(
            counts["display"][n]["target"] >= counts["full"][n]["target"] for n in names
        ),
        "intervals": all(counts["display"][n]["target"] == 5 for n in RANGES),
        "valid": total["display"]["target"] + total["display"]["range"]
        == total["display"]["n"],
        "uses_short": total["display"]["short"] >= 36,
    }

    def ratio(group):
        costs = []
        for a in ARMS:
            n = sum(counts[a][name]["target"] for name in group)
            if not n:
                return None
            costs.append(sum(counts[a][name]["usd"] for name in group) / n)
        return costs[1] / costs[0] if costs[0] else None

    observed = ratio(names)
    rng = random.Random(20261224)
    draws = [ratio(rng.choices(names, k=len(names))) for _ in range(10000)]
    ci = None
    if None not in draws:
        draws.sort()
        ci = [draws[249], draws[9749]]
    return {
        "counts": counts,
        "total": total,
        "guards": guards,
        "ratio": observed,
        "interval": ci,
        "met": all(guards.values()) and observed is not None and observed <= 0.90,
    }


def check(root):
    plan = read(HERE.parent / "reports/2026-12-24-artifact-label-plan.json")
    report = read(root / "report.json")
    rows = report.pop("trials")
    usd = report.pop("estimated_usd")
    if report != plan or any(sha(HERE / k) != v for k, v in plan["sources"].items()):
        raise ValueError("registration drift")
    receipts = []
    for (name, n, arm), t in zip(plan["order"], rows, strict=True):
        folder = root / f"{name}-{n}-{arm}"
        (r,) = read_lines(folder / "meter.jsonl")
        usage = r["usage"]
        if (
            (name, n, arm) != (t["case"], t["repetition"], t["arm"])
            or r["model"] != plan["model"]
            or r["http_status"] != 200
            or not r["current_prompt"]
            or t["input"] != usage["input_tokens"]
            or t["output"] != usage["output_tokens"]
            or t["cached"] != usage["input_tokens_details"]["cached_tokens"]
            or t["usd"] != quote(r["model"], usage)
            or t["usd"] != r["estimated_usd"]
            or read_lines(folder / "meter.starts") != [{"id": r["id"], "index": 1}]
            or (t["choice"] in ("target", "range") and r["calls"] != ["artifact_read"])
        ):
            raise ValueError("receipt mismatch")
        receipts.append(r)
    for key in ("response_id", "id", "provider_request_id"):
        ids = {r[key] for r in receipts}
        if len(ids) != 80 or not all(ids):
            raise ValueError("unmatched calls")
    if (
        ledger_check(read_lines(root / "ledger.jsonl"), receipts, plan["usd_cap"])
        != usd
    ):
        raise ValueError("settlement mismatch")
    return {
        "driver": sha(Path(__file__)),
        "source": sha(root / "report.json"),
        **gates(rows),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("use a new output")
    save(args.output, check(args.root))
