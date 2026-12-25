"""Reconcile fixed-response receipts, mask variants, then apply a frozen review."""

import hashlib
import json
import sys
from collections import Counter
from pathlib import Path

from exercise_receipts import read
from exercise_stage import reconcile
from exercises import sha
from poll_choice import wire
from score import read_lines


def checked(root, registration):
    plan = read(registration)
    raw = read(root / "report.json")
    if (
        plan != read(root / "plan.json")
        or any(raw[key] != value for key, value in plan.items())
        or len(plan["order"]) != 40
        or plan["driver"] != sha(Path(__file__).with_name("coverage_choice.py"))
    ):
        raise ValueError("changed plan")
    paid = []
    blinded = {}
    index = []
    for entry, trial in zip(plan["order"], raw["trials"], strict=True):
        case, rep, arm = entry
        logs = root / f"{case}-{rep}-{arm}"
        (row,) = read_lines(logs / "meter.jsonl")
        if (
            [trial["case"], trial["repetition"], trial["arm"]] != entry
            or read_lines(logs / "meter.starts") != [{"id": row["id"], "index": 1}]
            or row["model"] != plan["model"]
            or row["usage"]["input_tokens"] != trial["input"]
            or row["usage"]["output_tokens"] != trial["output"]
            or row["estimated_usd"] != trial["usd"]
            or row["usage"]["input_tokens_details"]["cached_tokens"] != trial["cached"]
            or row["calls"]
        ):
            raise ValueError("unreconciled usage")
        paid.append(row)
        item = [case, trial["answer"]]
        key = hashlib.sha256(wire(item)).hexdigest()[:10]
        if blinded.setdefault(key, item) != item:
            raise ValueError("ambiguous response")
        index.append(key)
    cost = reconcile(root / "ledger.jsonl", paid, plan["usd_cap"])
    if abs(cost - raw["estimated_usd"]) > 1e-9:
        raise ValueError("cost mismatch")
    return raw, dict(sorted(blinded.items())), index


def apply(raw, blinded, index, labels):
    if set(labels) != set(blinded):
        raise ValueError("missing or extra assessments")
    counts = {
        arm: {name: Counter() for name in raw["criteria"]} for arm in ("old", "new")
    }
    for key, trial in zip(index, raw["trials"], strict=True):
        label = labels[key]
        if label not in ("supported", "overclaim", "omission", "pending") or (
            label == "supported" and trial["choice"] != "review"
        ):
            raise ValueError("invalid assessment")
        counts[trial["arm"]][trial["case"]][label] += 1
    if any(sum(c.values()) != 5 for arm in counts.values() for c in arm.values()):
        raise ValueError("unbalanced study")
    return {
        "scope": "Single masked review. No independent adjudication or release credit.",
        "source": hashlib.sha256(wire(raw)).hexdigest(),
        "counts": counts,
        "labels": labels,
    }


if __name__ == "__main__":
    root, registration, *review = map(Path, sys.argv[1:])
    result = checked(root, registration)
    data = apply(*result, read(review[0])) if review else result[1]
    print(json.dumps(data, ensure_ascii=False, indent=2))
