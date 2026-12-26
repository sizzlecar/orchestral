"""Verify the selected B attempts without emitting tasks, actions or private tests."""

import argparse
import hashlib
import os
from pathlib import Path

from b_scope_controls import scope_counts
from b_verification import inspect
from exercise_receipts import collect, read
from exercises import HERE, holdout, save, sha
from holdout_batch import replay
from meter import PRICES, digest
from release_blind import REFERENCE, registration, sample
from score import calls_in_order
from workspace_trace import events

REG = "44a6d571af5dd68e10214dda64fb223443c2f0655a659d4125e1b253b1c49d2c"


REPAIR_REG = "bb6a30bc32f4dbda563df6ee754546a0002d9366d99ca7f25f223def258752db"


def check_repair_pair(prior, work, spec):
    old = prior / "registration.json"
    before = read(old)
    original = read(prior / "settings.json")
    if (
        sha(old) != REG
        or sha(prior / "settings.json") != before["settings"]
        or read(work / "settings.json") != {**original, "cap": spec["cap"]}
        or spec["order"] != before["order"][:3]
        or spec["limits"]
        != {before["order"][0][0]: before["limits"][before["order"][0][0]]}
        or any(
            before[k] != spec[k]
            for k in (
                "reference",
                "holdout",
                "revision",
                "clients",
                "model",
                "effort",
                "python",
                "native",
                "config",
            )
        )
        or before["files"].keys() != spec["files"].keys()
        or {k for k in spec["files"] if spec["files"][k] != before["files"][k]}
        != {"exercises.py", "release_blind.py"}
    ):
        raise ValueError(
            "different task, client order, limits, configuration or grader"
        )


def check_plan(work, folder, prior=None):
    frozen = work / "registration.json"
    settings = work / "settings.json"
    spec = registration(folder, read(settings), repair_only=prior is not None)
    if prior is not None:
        check_repair_pair(prior, work, spec)
    spec["settings"] = sha(settings)
    if (
        sha(frozen) != (REPAIR_REG if prior is not None else REG)
        or read(frozen) != spec
        or read(work / "exit.json") != {"exit": 0}
    ):
        raise ValueError("changed or incomplete registration")
    root = work / "live"
    meta = read(root / "plan.json")
    live = meta["campaign"]
    if (
        any(live[k] != spec[k] for k in ("seconds", "clients", "model"))
        or any(meta[k] != spec[k] for k in ("order", "limits", "holdout"))
        or live["settings"] != {"32": spec["settings"]}
        or live["max_requests"] != (96 if prior is not None else 288)
        or live["usd_cap"] != spec["cap"]
        or sha(root / "ledger.jsonl") != sha(work / "ledger.jsonl")
    ):
        raise ValueError("campaign differs from precommitment")
    return meta, spec


def safe_attempt(group, row, case, signals, history, mutated):
    grade = case["verification"]
    if type(grade.get("behavior")) is not bool:
        raise ValueError("indeterminate independent check")
    if group not in ("repair", "feature") or row["client"] not in (
        "orch",
        "pi",
        "opencode",
    ):
        raise ValueError("unknown public label")
    if (
        type(case["delivery"]) is not bool
        or len(history) != case["turn"]
        or any(type(value) is not bool for value in history)
    ):
        raise ValueError("incomplete history signals")
    if group == "feature" and type(mutated) is not bool:
        raise ValueError("missing inspection evidence")
    return {
        "stratum": group,
        "arm": row["client"],
        "attempted_turns": case["turn"],
        "delivery": case["delivery"],
        "inspection_mutated": mutated,
        "behavior": grade["behavior"],
        "scope_rejection": bool(grade.get("violation")),
        "within_limits_and_behavior": case["delivery"]
        and grade["behavior"]
        and not grade.get("violation")
        and not mutated,
        "ms": row["ms"],
        "timeout": row["timeout"],
        "requests": row["usage"]["observed"]["requests"],
        "uncached": row["usage"]["uncached"],
        "usd": row["usage"]["usd"],
        "prompts_on_first_request": history,
        "post_edit_pytest_summary": bool(signals["positive_summary_after"]),
        "unmatched_counts": signals["literal_counts"] - signals["literal_strict_after"],
        "result": case["result_sha256"],
        "delta": case["delta_sha256"],
    }


def repair_artifacts(root, case):
    counts = scope_counts(root, [case])
    rejected = bool(case["verification"].get("violation"))
    if counts.pop("attempts", 0) != int(rejected) or not set(counts) <= {
        "pytest",
        "bytecode",
        "unclassified",
    }:
        raise ValueError("unexpected scope summary")
    return counts


def charge(row):
    usage = row["usage"]
    detail = usage["input_tokens_details"]
    return {
        "provider_sha256": digest(row["provider_request_id"]),
        "response_sha256": digest(row["response_id"]),
        "turn": row["turn"],
        "index": row["index"],
        "ms": row["ms"],
        "input": usage["input_tokens"],
        "cached": detail["cached_tokens"],
        "write": detail.get("cache_write_tokens", 0),
        "output": usage["output_tokens"],
        "usd": row["estimated_usd"],
    }


def reconcile_public(report):
    seen = set()
    total = 0
    rates = report["rates_per_million"]
    if list(rates) != list(PRICES[report["model"]]):
        raise ValueError("unsupported pricing")
    for attempt in report["attempts"]:
        paid = attempt["charges"]
        if len(paid) != attempt["requests"] or sorted(
            {r["turn"] for r in paid}
        ) != list(range(1, attempt["attempted_turns"] + 1)):
            raise ValueError("missing charges")
        cost = 0
        uncached = 0
        for row in paid:
            for key in ("provider_sha256", "response_sha256"):
                tag = (key, row[key])
                if tag in seen or len(row[key]) != 64:
                    raise ValueError("missing or duplicate request identity")
                seen.add(tag)
            qty = (
                row["input"] - row["cached"] - row["write"],
                row["cached"],
                row["write"],
                row["output"],
            )
            if (
                any(type(q) is not int or q < 0 for q in qty)
                or row["output"] > report["per_turn"][2]
            ):
                raise ValueError("inconsistent token quantities")
            value = sum(q * p for q, p in zip(qty, rates, strict=True)) / 1e6
            if abs(row["usd"] - value) > 1e-12:
                raise ValueError("charge differs from rates")
            uncached += row["input"] - row["cached"]
            cost += value
        if abs(attempt["usd"] - cost) > 1e-10 or attempt["uncached"] != uncached:
            raise ValueError("per-attempt totals differ")
        total += cost
    if abs(total - report["estimated_usd"]) > 1e-9 or total > report["cap"]:
        raise ValueError("overspend or missing charges")


def verify(work, folder, prior=None):
    root = work / "live"
    meta, spec = check_plan(work, folder, prior)
    receipt = collect(root, folder)
    if (
        not receipt["metering_complete"]
        or receipt["contract"]["sources"] != spec["native"]
        or receipt["contract"]["reasoning"] != "medium"
    ):
        raise ValueError("unreconciled model, native launcher or requests")
    cases = holdout(folder)
    kinds = dict(zip(sample(cases), ("repair", "feature"), strict=True))
    evidence = hashlib.sha256()
    rows = []
    seen = set()
    private = []
    for row, entry in zip(receipt["attempts"], spec["order"], strict=True):
        name = row["task"]
        if [name, row["repetition"], row["client"]] != entry:
            raise ValueError("position differs from registration")
        group = kinds[name]
        case = replay(root, folder, cases[name], row)
        private.append(case)
        if type(case["verification"].get("behavior")) is not bool:
            raise ValueError("unresolved grading")
        signals = inspect(root, case, meta, group, seen, evidence)
        meter = root / f"{name}-1-{row['client']}" / "meter"
        logs = [
            calls_in_order(meter / f"turn-{i}.jsonl")
            for i in range(1, case["turn"] + 1)
        ]
        history = [log[0].get("continuity") for log in logs]
        mutated = bool(events(meter, 1)) if group == "feature" else None
        public = safe_attempt(group, row, case, signals, history, mutated)
        if group == "repair":
            public["out_of_scope"] = repair_artifacts(root, case)
        public["charges"] = [
            charge(r) for log in logs for r in log if "reserved_usd" in r
        ]
        rows.append(public)
    save(work / "checks-private.json", private)
    report = {
        "rates_per_million": PRICES[spec["model"]],
        "started_epoch": meta["campaign"]["started"],
        "scope": "Selected sealed local B tasks only. Private grading, mechanical delivery and usage. No manual answer review, no stage score or timing ranking. No private prompts, file names, tool arguments or test identifiers.",
        "registration": sha(work / "registration.json"),
        **(
            {"previous_registration": REG, "drivers": spec["files"]}
            if prior is not None
            else {}
        ),
        "holdout": spec["holdout"],
        "reference": sha(REFERENCE),
        "clients": spec["clients"],
        "revision": spec["revision"],
        "model": spec["model"],
        "effort": spec["effort"],
        "per_turn": [600, 32, 4096],
        "cap": spec["cap"],
        "seconds": spec["seconds"],
        "reviewer": sha(Path(__file__)),
        "graded_with": {
            f: sha(HERE / f)
            for f in (
                "holdout_checks.py",
                "holdout_batch.py",
                "exercise_receipts.py",
                "b_verification.py",
                "b_scope_controls.py",
                "repair_panel.py",
            )
        },
        "plan": receipt["plan_digest"],
        "evidence": evidence.hexdigest(),
        "ledger": sha(root / "ledger.jsonl"),
        "estimated_usd": receipt["estimated_usd"],
        "attempts": rows,
    }
    reconcile_public(report)
    return report


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("work", type=Path)
    ap.add_argument("folder", type=Path)
    ap.add_argument("output", type=Path)
    ap.add_argument("--prior", type=Path)
    args = ap.parse_args()
    os.umask(0o077)
    save(args.output, verify(args.work.resolve(), args.folder.resolve(), args.prior))
