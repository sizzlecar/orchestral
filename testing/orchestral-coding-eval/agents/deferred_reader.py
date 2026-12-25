"""Offline first-use coverage and complete-pair accounting for the Sol spot check."""

import json
import sys
from collections import Counter
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercises import sha
from foreground_visibility import cases
from native_evidence import ledger_check
from remaining_cases import ALL_CASES
from response_rounds import matched
from score import calls_in_order, read_lines
from session import regular_file
from short_repair_audit import FILES, inspect, summarize
from short_repair_cases import register


def coverage(prior, recovery, transfer, receipt):
    summary = Counter(early_reader=0)
    tasks = {}
    for key, d, _, _, turns in cases(prior, recovery, transfer, receipt):
        if key[-1] != "orch":
            continue
        (journal,) = (d / "session-journals").rglob("session-*.json")
        records = json.loads(regular_file(journal))
        exchanges = iter(
            r["payload"]
            for r in records
            if r["payload"]["type"] == "tool_exchange_committed"
        )
        active = False
        stats = Counter(sessions=1)
        for n in range(1, turns + 1):
            raw = calls_in_order(d / f"meter/turn-{n}.jsonl")
            for _, row, batch in matched(
                raw, load(d, "orch", n, expand_artifacts=False)
            ):
                stats["requests"] += 1
                if not active:
                    stats["deferred"] += 1
                if "artifact_read" in row["calls"]:
                    stats["read_requests"] += 1
                    if not active:
                        stats["early_reader"] += 1
                if not batch:
                    continue
                ex = next(exchanges)
                if row["calls"] != [
                    x["name"]
                    for x in ex["assistant"]["content"]
                    if x["type"] == "tool_call"
                ]:
                    raise ValueError("mismatched exchange")
                active = active or bool(ex["retained_artifacts"])
        if next(exchanges, None):
            raise ValueError("extra exchange")
        stats["never_retained"] += int(not active)
        tasks.setdefault(key[1], Counter()).update(stats)
        summary.update(stats)
    return {"totals": summary, "tasks": tasks}


REGISTRATION = "157eafb876cbcb1d2ebcc3f1fc6f0c629af0d1dda99d88560ec5994d46c04c22"


def stopped(folder, labels, model, cap, seen):
    # Verify the recorded pre-response disconnect independently of the complete
    # attempts. Neither the reservation nor the local denial is a paid receipt.
    d = folder / labels[0]
    res = read(d / "result.json")
    log = d / "meter/turn-1.jsonl"
    first, denial = calls_in_order(log)
    key = first["id"]
    if (
        res["case"] != folder.name
        or res["arm"] != labels[0].split("-", 1)[1]
        or set(res["files"]) != FILES
        or any(sha(d / p) != v for p, v in res["files"].items())
        or res["exit"] == 0
        or res["check"]["behavior"]
        or load(d, "orch", 1)
        or read(d / "initial.json") != read(d / "final.json")
        or first["requested_model"] != model
        or first["rejected"] != "SSLEOFError"
        or any(
            k in first
            for k in ("provider_request_id", "usage", "response_id", "estimated_usd")
        )
        or denial["rejected"] != "campaign cap"
        or "reserved_usd" in denial
        or ("local", key) in seen
        or {p.name for p in folder.iterdir()} != {labels[0], "ledger.jsonl"}
        or read_lines(log.with_suffix(".starts")) != [{"index": 1, "id": key}]
        or read_lines(folder / "ledger.jsonl")
        != [{"id": key, "phase": "reserve", "usd": first["reserved_usd"]}]
        or not first["reserved_usd"] <= cap < 2 * first["reserved_usd"]
    ):
        raise ValueError("changed stop evidence")
    seen.add(("local", key))
    return {
        "arm": res["arm"],
        "receipt": sha(d / "result.json"),
        "primary": False,
        "issued": 1,
        "unsettled": 1,
        "denied": 1,
        "reason": first["rejected"],
        "usd": None,
        "not_started": labels[1:],
    }


def review(base):
    path = base / "plan.json"
    if sha(path) != REGISTRATION:
        raise ValueError("changed plan")
    plan = read(path)
    if any(sha(base / p) != h for p, h in plan["hashes"].items()) or any(
        sha(base / a) != plan["arms"][a] for a in ("prior", "candidate")
    ):
        raise ValueError("changed inputs")
    seen = set()
    rows = []
    stops = {}
    for case, labels in plan["orders"].items():
        folder = base / "live" / case
        if not (folder / labels[1]).exists():
            stops[case] = stopped(
                folder, labels, plan["model"], plan["cap_per_case"], seen
            )
            continue
        requests = []
        for label in labels:
            trial, issued = inspect(
                folder / label,
                case,
                label.split("-")[1],
                seen,
                model=plan["model"],
                limits=plan["limits"],
            )
            rows.append(trial)
            requests.extend(issued)
        ledger_check(
            read_lines(folder / "ledger.jsonl"), requests, plan["cap_per_case"]
        )
    return {
        "registration": REGISTRATION,
        "plan": plan,
        "interrupted": stops,
        "billing_complete": not stops,
        "complete_groups_only": summarize(rows),
        "trials": rows,
    }


if __name__ == "__main__":
    register(ALL_CASES)
    base, prior, recovery, transfer = map(Path, sys.argv[1:])
    receipt = (
        Path(__file__).resolve().parents[1] / "reports/2026-12-24-foreground-nine.json"
    )
    data = review(base)
    data["historic_coverage"] = coverage(prior, recovery, transfer, receipt)
    print(json.dumps(data, ensure_ascii=False, indent=2))
