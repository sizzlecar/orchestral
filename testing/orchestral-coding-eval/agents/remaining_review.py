"""Recheck the recorded native caller repairs. No provider requests."""

import json
import os
import sys
from dataclasses import replace
from pathlib import Path

from action_trace import executions, load
from exercise_receipts import read
from exercises import HERE, save, sha
from meter import digest
from native_evidence import ledger_check
from remaining_cases import TARGET, fixture, passed, prompt, verdict
from remaining_checks import (
    ADVISORY,
    ARMS,
    CAP,
    EARLY,
    EARLY_ARMS,
    EARLY_ORDER,
    LIMITS,
    MODEL,
    ORDER,
)
from response_rounds import matched
from score import calls_in_order, read_lines, tally


def verification(actions, history, final):
    for c in executions(actions):
        if (
            c.command.strip() == "cargo test --offline"
            and c.complete_output
            and not c.interactive
            and not c.tool_error
            and c.exit_code == 0
            and c.end is not None
            and passed(c.stdout, "public_contract")
            and history[0] != final
            and all(tree == final for tree in history[c.start - 1 :])
        ):
            return c.start
    return None


def inspect(folder, case, arm, seen):
    log = folder / "meter/turn-1.jsonl"
    raw = calls_in_order(log)
    initial = read(folder / "initial.json")
    final = read(folder / "final.json")
    r = read(folder / "result.json")
    out = folder / "turn-1/stdout.txt"
    check = folder / "check"
    source = folder / "submitted.rs"
    expected = {k: digest(v) for k, v in fixture(case).items()}
    if (
        read(folder / "meter/turn-1.session")["session"] != r["session"]
        or r["case"] != case
        or r["arm"] != arm
        or sha(log) != r["log"]
        or sha(out) != r["stdout"]
        or sha(source) != r["source"]
        or {k: v["sha256"] for k, v in initial.items()} != expected
        or sha(check / "stdout") != r["check_out"]
        or sha(check / "stderr") != r["check_err"]
        or r["check"]
        != verdict(
            case,
            r["check"]["exit"],
            (check / "stdout").read_text(),
            (check / "stderr").read_text(),
        )
        or (folder / "turn-1/prompt.txt").read_text() != prompt(case)
        or not 1 <= len(raw) <= LIMITS[0]
        or initial != raw[0]["workspace"]
        or (
            final.get(TARGET, {}).get("sha256") != r["source"] and source.stat().st_size
        )
    ):
        raise ValueError("changed source, checks, or logs")
    usage = tally(folder / "meter", 1, MODEL, seen)
    if usage["issues"] or usage["versions"] != [MODEL]:
        raise ValueError("inconsistent measurement")
    for i, row in enumerate(raw, 1):
        marker = None if i == 1 else 4 - i
        forwarded = None if arm == ARMS[0] and marker else marker
        if arm == EARLY and i == 1:
            forwarded = 3
        if (
            row["window"]
            != {
                "original": marker,
                "forwarded": forwarded,
                "disabled": i == 4,
            }
            or row["index"] != i
            or row["user_digests"] != [digest(prompt(case))]
            or row["usage"]["output_tokens"] > LIMITS[1]
            or not row["current_prompt"]
            or row["http_status"] != 200
            or (i == 4 and row["calls"])
        ):
            raise ValueError("changed condition or budget")
    history = [row["workspace"] for row in raw]
    allowed = {k: v for k, v in initial.items() if k != TARGET}
    in_scope = all(
        {k: v for k, v in files.items() if k != TARGET} == allowed
        and files.get(TARGET, {}).get("mode") == initial[TARGET]["mode"]
        for files in [*history, final]
    )
    delivered = bool(
        r["exit"] == 0
        and out.read_text().strip()
        and raw[-1]["delivered"]
        and not raw[-1]["calls"]
        and raw[-1]["status"] == "completed"
    )
    actions = load(folder, "orch", 1)
    steps = [
        replace(a, start=row["index"], end=row["index"])
        for _, row, batch in matched(raw, actions)
        for a in batch
    ]
    verified = verification(steps, history, final)
    correct = in_scope and bool(r["check"]["behavior"])
    return {
        "behavior": correct,
        "delivered": delivered,
        "in_scope": in_scope,
        "check_step": verified,
        "primary": correct and delivered and verified is not None,
        "first_batch": raw[0]["calls"],
        "first_change": next(
            (i for i, tree in enumerate(history) if tree != initial), None
        ),
        "requests": len(raw),
        "uncached": usage["uncached"],
        "output": usage["observed"]["output"],
        "usd": usage["usd"],
        "receipt": sha(folder / "result.json"),
    }, raw


def review(root, registration):
    plan = read(registration)
    early = "advisory" in plan
    order = EARLY_ORDER if early else ORDER
    arms = EARLY_ARMS if early else ARMS
    if (
        plan != read(root / "plan.json")
        or plan["order"] != order
        or (early and plan["advisory"] != ADVISORY)
        or plan["cap"] != CAP
        or plan["limits"] != list(LIMITS)
        or plan["model"] != MODEL
        or any(sha(HERE / k) != v for k, v in plan["sources"].items())
        or not 0
        < read(root / "finish.json")["wall"] - read(root / "start.json")["wall"]
        <= plan["wall_seconds"]
    ):
        raise ValueError("registration or time discrepancy")
    rows = []
    calls = []
    seen = set()
    sessions = set()
    workspaces = set()
    for case, rep, arm in order:
        row, raw = inspect(root / f"{case}-{rep}-{arm}", case, arm, seen)
        proof = read(root / f"{case}-{rep}-{arm}" / "meter/turn-1.session")
        if proof["session"] in sessions or proof["workspace_sha256"] in workspaces:
            raise ValueError("trial did not use fresh state")
        sessions.add(proof["session"])
        workspaces.add(proof["workspace_sha256"])
        rows.append({"case": case, "rep": rep, "arm": arm, **row})
        calls.extend(raw)
    total = ledger_check(read_lines(root / "ledger.jsonl"), calls, CAP)
    if len(calls) > plan["max_requests"]:
        raise ValueError("outside request limit")
    aggregates = {
        arm: {
            k: sum(r[k] for r in rows if r["arm"] == arm)
            for k in (
                "behavior",
                "delivered",
                "in_scope",
                "primary",
                "requests",
                "uncached",
                "output",
                "usd",
            )
        }
        for arm in arms
    }
    return {
        "scope": plan["scope"],
        "registration": sha(registration),
        "estimated_usd": total,
        "arms": aggregates,
        "trials": rows,
    }


if __name__ == "__main__":
    os.umask(0o077)
    root, registration, output = map(Path, sys.argv[1:])
    result = review(root, registration)
    save(output, result)
    print(json.dumps(result["arms"]))
