"""Reconcile short repair trials against archived native sessions, traces and the ledger."""

import json
import sys
from dataclasses import replace
from itertools import product
from math import ceil
from pathlib import Path
from statistics import mean

from action_trace import executions, load
from exercise_receipts import read
from exercises import sha
from meter import digest
from native_evidence import final_text, ledger_check
from remaining_cases import ALL_CASES, TARGET, fixture, prompt, verdict
from remaining_review import verification
from response_rounds import matched
from score import calls_in_order, read_lines, tally
from short_repair_cases import register

REGISTRATIONS = (
    "854b306d3bb2b581839eace45dc012f1ba58c56d3cf52e30166780db9f85549d",
    "45d8d5ff8d038caa723c1c1b982757bcf234ae8ae8bcc6f0d79b0c1879c9e9a0",
    "128fed896f39b62cd9cb6f9101d0b83a892360021bb63d3322d27984bb799f63",
)
FILES = {
    "initial.json",
    "final.json",
    "meter/turn-1.jsonl",
    "meter/turn-1.session",
    "turn-1/prompt.txt",
    "turn-1/stdout.txt",
    "turn-1/stderr.txt",
    "submitted.rs",
    "check/stdout",
    "check/stderr",
}


def changed_by_second(history, final):
    # Snapshots are taken before each request, not after each action.
    return (
        len(history) >= 3
        and history[0] != final
        and all(t == final for t in history[2:])
    )


def repro(commands, case):
    return any(
        c.start == 1
        and c.command.strip() == "cargo test --offline"
        and c.exit_code == 101
        and c.complete_output
        and f"error[{ALL_CASES[case][-1]}]" in c.stdout + c.stderr
        for c in commands
    )


def pending_request(row):
    """A disconnected request consumes a slot but has no response or known charge."""
    if row.get("rejected") not in ("RemoteDisconnected", "SSLEOFError"):
        return False
    if (
        row.get("delivered")
        or not row.get("id")
        or any(
            k in row
            for k in (
                "usage",
                "provider_request_id",
                "response_id",
                "estimated_usd",
                "calls",
                "http_status",
            )
        )
    ):
        raise ValueError("conflicting disconnected response")
    return True


def reconcile(ledger, issued, cap):
    pending = {r["id"]: r["reserved_usd"] for r in issued if pending_request(r)}
    if [x["id"] for x in ledger if x["phase"] == "reserve"] != [
        r["id"] for r in issued
    ]:
        raise ValueError("reservation order changed")
    unresolved = [x for x in ledger if x["id"] in pending]
    if (
        sum(pending.values()) > cap
        or len(unresolved) != len(pending)
        or any(
            x["phase"] != "reserve" or not 0 < x["usd"] == pending[x["id"]]
            for x in unresolved
        )
    ):
        raise ValueError("unresolved charge mismatch")
    # Conservatively count open reservations against the entire ledger's cap.
    ledger_check(
        [x for x in ledger if x["id"] not in pending],
        [r for r in issued if r["id"] not in pending],
        cap - sum(pending.values()),
    )


def inspect(d, case, arm, seen, *, model, limits):
    r = read(d / "result.json")
    n = "orch" if arm in ("prior", "candidate") else arm
    if (
        r["case"] != case
        or r["arm"] != arm
        or set(r["files"]) != FILES
        or any(sha(d / p) != h for p, h in r["files"].items())
    ):
        raise ValueError("trial drift")
    raw = calls_in_order(d / "meter/turn-1.jsonl")
    issued = [row for row in raw if "reserved_usd" in row]
    u = tally(d / "meter", 1, model, seen)
    pending = [row for row in issued if pending_request(row)]
    for row in pending:
        key = ("local", row["id"])
        if key in seen:
            raise ValueError("duplicate disconnected request")
        seen.add(key)
    expected_issues = ["missing request identity"] if pending else []
    if (
        u["issues"] != expected_issues
        or u["versions"] != [model]
        or not 1 <= len(issued) <= limits[0]
    ):
        raise ValueError("meter issue")
    if [r["index"] for r in issued] != list(range(1, len(issued) + 1)):
        raise ValueError("unexpected requests")
    if any(
        row["usage"]["output_tokens"] > limits[1]
        or row["http_status"] != 200
        or row.get("disconnected")
        or row.get("rejected")
        for row in issued
        if not pending_request(row)
    ):
        raise ValueError("invalid request")
    initial, final = [read(d / f"{key}.json") for key in ("initial", "final")]
    h = [row["workspace"] for row in issued]
    if (
        (d / "turn-1/prompt.txt").read_text() != prompt(case)
        or h[0] != initial
        or {k: v["sha256"] for k, v in initial.items()}
        != {k: digest(v) for k, v in fixture(case).items()}
    ):
        raise ValueError("fixture drift")
    expected = verdict(
        case,
        r["check"]["exit"],
        (d / "check/stdout").read_text(),
        (d / "check/stderr").read_text(),
    )
    if (
        final.get(TARGET, {}).get("sha256") != sha(d / "submitted.rs")
        or r["check"] != expected
    ):
        raise ValueError("source or grade drift")

    def rest(tree):
        return {k: v for k, v in tree.items() if k != TARGET}

    scope = all(
        rest(tree) == rest(initial)
        and tree.get(TARGET, {}).get("mode") == initial[TARGET]["mode"]
        for tree in [*h, final]
    )
    correct = scope and r["check"]["behavior"]
    answer = final_text(n, (d / "turn-1/stdout.txt").read_text())
    delivered = bool(
        answer
        and r["exit"] == 0
        and raw[-1].get("delivered")
        and not raw[-1]["calls"]
        and raw[-1]["status"] == "completed"
    )
    actions = load(d, n, 1)
    steps = [
        replace(a, start=row["index"], end=row["index"])
        for _, row, batch in matched(
            [row for row in raw if not pending_request(row)], actions
        )
        for a in batch
    ]
    check = verification(steps, h, final)
    commands = executions(steps)
    skipped = any(
        "git status" in c.command
        and "&&" in c.command.split("git status", 1)[1]
        and c.exit_code == 128
        and "not a git repository" in (c.stdout + c.stderr)
        for c in commands
    )
    ob = u["observed"]
    first = issued[0].get("usage")
    known = [r for r in issued if not pending_request(r)]
    return {
        "case": case,
        "arm": arm,
        "rep": int(d.name[0]),
        "receipt": sha(d / "result.json"),
        "in_scope": scope,
        "behavior": correct,
        "check_step": check,
        "verified": check is not None,
        "delivered": delivered,
        "primary": bool(correct and check and delivered),
        "short_circuit": skipped,
        "early_change": changed_by_second(h, final),
        "first_repro": repro(commands, case),
        "unsettled": len(pending),
        "known_usd": sum(row["estimated_usd"] for row in known),
        "first_batch": len(raw[0]["calls"]) if first else None,
        "first_input": first["input_tokens"] if first else None,
        "first_cached": first["input_tokens_details"]["cached_tokens"]
        if first
        else None,
        "first_usd": issued[0].get("estimated_usd"),
        "tools": len(steps),
        "requests": ob["requests"],
        "denied": sum(row.get("rejected") == "request cap" for row in raw),
        "ms": r["ms"],
        "input": None if pending else ob["input"],
        "output": None if pending else ob["output"],
        "cached": None if pending else ob.get("cached", 0),
        "usd": u["usd"],
    }, issued


def summarize(rows):
    totals = {}
    for arm in dict.fromkeys(r["arm"] for r in rows):
        group = [r for r in rows if r["arm"] == arm]
        totals[arm] = {
            "n": len(group),
            "other_primary": sum(
                r["primary"] and r["case"] != "argument" for r in group
            ),
            **{
                key: None
                if any(r[key] is None for r in group)
                else sum(r[key] for r in group)
                for key in (
                    "primary",
                    "behavior",
                    "in_scope",
                    "verified",
                    "delivered",
                    "short_circuit",
                    "early_change",
                    "first_repro",
                    "first_batch",
                    "first_input",
                    "first_cached",
                    "first_usd",
                    "requests",
                    "unsettled",
                    "known_usd",
                    "denied",
                    "tools",
                    "ms",
                    "input",
                    "cached",
                    "output",
                    "usd",
                )
            },
        }
    return totals


def paired(rows):
    """Enumerate the task bootstrap, preserving all repetitions and pairings."""
    delta = {}
    for case in dict.fromkeys(r["case"] for r in rows):
        group = [
            r for r in rows if r["case"] == case and r["arm"] in ("prior", "candidate")
        ]
        pairs = {(r["rep"], r["arm"]): int(r["primary"]) for r in group}
        reps = {r["rep"] for r in group}
        if not reps or len(group) != len(pairs) or len(pairs) != 2 * len(reps):
            raise ValueError("incomplete or duplicate repair pair")
        delta[case] = mean(pairs[i, "candidate"] - pairs[i, "prior"] for i in reps)
    n = len(delta)
    if not 1 <= n <= 6:
        raise ValueError("expected a registered small panel")
    values = sorted(sum(sample) / n for sample in product(delta.values(), repeat=n))
    return {
        "primary_delta": delta,
        "mean": sum(delta.values()) / n,
        "task_bootstrap_95": [
            values[ceil(len(values) * q) - 1] for q in (0.025, 0.975)
        ],
    }


def audit(base, registration, seen):
    path = base / "plan.json"
    if sha(path) != registration:
        raise ValueError("registration mismatch")
    plan = read(path)
    if any(sha(base / p) != h for p, h in plan["hashes"].items()) or any(
        sha(base / a) != plan["arms"][a] for a in ("prior", "candidate")
    ):
        raise ValueError("changed inputs")
    rows = []
    for case, labels in plan["orders"].items():
        requests = []
        folder = base / "live" / case
        for label in labels:
            trial, issued = inspect(
                folder / label,
                case,
                label.split("-")[1],
                seen,
                model=plan["model"],
                limits=plan["limits"],
            )
            requests.extend(issued)
            rows.append(trial)
        reconcile(read_lines(folder / "ledger.jsonl"), requests, plan["cap_per_case"])
    return {
        "plan": plan,
        "registration": registration,
        "paired": paired(rows),
        "totals": summarize(rows),
        "trials": rows,
    }


if __name__ == "__main__":
    root = Path(sys.argv[1])
    register(ALL_CASES)
    seen = set()
    for base, registration in zip(
        [root, root / "next", root / "confirm"], REGISTRATIONS, strict=True
    ):
        report = audit(base, registration, seen)
        trials = report.pop("trials")
        print(json.dumps(report, separators=(",", ":")))
        for row in trials:
            print(
                json.dumps({"registration": registration, **row}, separators=(",", ":"))
            )
