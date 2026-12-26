"""Apply the predeclared scope and speed gates to the prompt comparison."""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import idle_apply
from exercise_receipts import read
from exercises import HERE, save, sha
from idle_effect import aggregate, observation, verify
from idle_guidance import ORDER, design
from native_evidence import ledger_check
from score import read_lines

REG = HERE.parent / "reports/2026-12-26-idle-guidance-plan.json"


def judge(rows):
    if [[r["rep"], r["arm"]] for r in rows] != ORDER:
        raise ValueError("incomplete or reordered trial")
    totals = aggregate(rows)
    base, group = totals["base"], totals["group"]
    issues = []
    if any(
        s["observed"] != 3 or s["medians"]["before_ns"] is None for s in totals.values()
    ):
        issues.append("missing")
    if group["changed"] != 3 or any(
        group["scope"][label] != 3 for label in ("api", "cli")
    ):
        issues.append("incomplete feature")
    if group["scope"]["tests"] - base["scope"]["tests"] < 2:
        issues.append("test coverage")
    if (
        group["scope"]["docs"] < base["scope"]["docs"]
        or group["passed_checks"] < base["passed_checks"]
    ):
        issues.append("regression")
    if group["medians"]["upstream_ns"] * 5 > base["medians"]["upstream_ns"] * 6:
        issues.append("time")
    return {"totals": totals, "rejected_by": issues, "candidate": not issues}


def review(source, folder, cli, cfg, interpreter):
    frozen, _, _ = design(source, cli, cfg)
    assert sha(folder / "plan.json") == sha(REG) and read(REG) == frozen
    charges, rows = [], []
    supplemental = []
    for rep, arm in ORDER:
        slot = folder / f"{rep}-{arm}"
        meter, item = observation(slot, rep, arm, frozen)
        charges.append(meter)
        target = slot / "proposals.json"
        calls = read(target)
        assert [c["name"] for c in calls] == item["calls"]
        if meter["status"] == "completed":
            result, coverage = verify(calls, cli, cfg, interpreter)
        else:
            result, coverage = (
                {"applied": False, "reason": "incomplete", "files": []},
                None,
            )
        if result.get("reason") == "outside_scope":
            # Separate, non-scoring evidence. Only the literal additional
            # documentation filename is allowed in this second replay.
            with patch.object(idle_apply, "FILES", idle_apply.FILES | {"USAGE.md"}):
                extra, flags = verify(calls, cli, cfg, interpreter)
            supplemental.append(
                {"rep": rep, "arm": arm, "application": extra, "coverage": flags}
            )
        item.update(proposals=sha(target), application=result, coverage=coverage)
        rows.append(item)
    for key in ("id", "response_id", "provider_request_id"):
        assert all(m[key] for m in charges) and len({m[key] for m in charges}) == len(
            charges
        )
    ledger = folder / "ledger.jsonl"
    cost = ledger_check(read_lines(ledger), charges, frozen["cap"])
    return {
        "plan": sha(REG),
        "review": sha(Path(__file__)),
        "verifier_python": sha(interpreter.resolve()),
        "ledger": sha(ledger),
        "estimated_usd": cost,
        "rows": rows,
        "summary": judge(rows),
        "non_scoring_with_usage_md": supplemental,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    source, folder, cli, cfg, interpreter, out = map(Path, sys.argv[1:])
    data = review(source, folder, cli, cfg, interpreter)
    save(out, data)
    print(json.dumps(data["summary"], indent=2))
