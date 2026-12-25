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

REGISTRATIONS = {
    "21baebb81cad6d7b53319abf6bbabfa767cb252624ea30f9c494d2872ea1abcc": (
        "coverage_choice.py",
        40,
    ),
    "1a1166606c39be4933b3291af79185b7866d6a9009b621aba1267746ac117d02": (
        "coverage_source.py",
        10,
    ),
}


def checked(root, registration):
    if sha(registration) not in REGISTRATIONS:
        raise ValueError("unregistered study")
    driver, requests = REGISTRATIONS[sha(registration)]
    plan = read(registration)
    raw = read(root / "report.json")
    if (
        plan != read(root / "plan.json")
        or any(raw[key] != value for key, value in plan.items())
        or len(plan["order"]) != requests
        or plan["driver"] != sha(Path(__file__).with_name(driver))
        or (
            "replay" in plan
            and plan["replay"] != sha(Path(__file__).with_name("coverage_choice.py"))
        )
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
    source = "replay" in raw
    arms = ("prior", "read") if source else ("old", "new")
    cases = ["recorded"] if source else raw["criteria"]
    counts = {arm: {name: Counter() for name in cases} for arm in arms}
    for key, trial in zip(index, raw["trials"], strict=True):
        label = labels[key]
        allowed = {"supported", "overclaim", "omission", "pending"}
        if source:
            allowed.add("identified")
        if label not in allowed or (
            label in ("supported", "identified") and trial["choice"] != "review"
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
