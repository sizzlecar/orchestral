"""Independently check DevIdle first batches and reconcile timing and charges."""

import json
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha
from idle_apply import apply
from idle_choice import ARMS, ORDER, check_response, plan
from idle_trial import TASK, prepare
from native_evidence import ledger_check
from score import read_lines

REG = HERE.parent / "reports/2026-12-26-idle-choice-plan.json"
AMEND = REG.with_name("2026-12-26-idle-choice-amendment.json")
LABELS = ("api", "cli", "tests", "docs")


def verify(proposals, cli, cfg, interpreter):
    try:
        calls = [
            {"name": a["name"], "arguments": json.loads(a["arguments"])}
            for a in proposals
        ]
    except (TypeError, ValueError):
        return {"applied": False, "reason": "invalid arguments", "files": []}, None
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp).resolve() / "workspace"
        prepare(TASK, work)
        result = apply(cli, cfg, work, calls)
        if not result["applied"]:
            return result, None
        result["digests"] = {
            name: sha(work / name) if (work / name).is_file() else None
            for name in result["files"]
        }
        code = "from idle_coverage import coverage;from pathlib import Path;import sys,json;print(json.dumps(coverage(Path(sys.argv[1]))))"
        raw = subprocess.check_output(
            [interpreter, "-B", "-c", code, work], cwd=HERE, timeout=110
        )
        return result, json.loads(raw)


def metrics(meter):
    check_response(meter)
    t = meter["timing_ns"]
    u = meter["usage"]
    assert t["received"] <= t["upstream"] <= t["headers"] <= t["eof"] <= t["finished"]
    first = t.get("first_delta")
    if first is not None:
        assert t["headers"] <= first <= t["eof"]
    return {
        "calls": meter["calls"],
        "status": meter["status"],
        "upstream_ns": t["eof"] - t["upstream"],
        "before_ns": None if first is None else first - t["upstream"],
        "output": u["output_tokens"],
        "reasoning": u["output_tokens_details"]["reasoning_tokens"],
        "input": u["input_tokens"],
        "cached": u["input_tokens_details"]["cached_tokens"],
        "usd": meter["estimated_usd"],
    }


def aggregate(rows):
    result = {}
    for arm in dict.fromkeys(r["arm"] for r in rows):
        group = sorted((r for r in rows if r["arm"] == arm), key=lambda r: r["rep"])
        passed = [r["coverage"] for r in group if r["coverage"]]
        result[arm] = {
            "n": len(group),
            "observed": sum(r["application"] is not None for r in group),
            "changed": sum(
                int(
                    r["status"] == "completed"
                    and r["application"] is not None
                    and r["application"]["applied"]
                    and "meter_timing.py" in r["application"]["files"]
                )
                for r in group
            ),
            "scope": {k: sum(int(c[k]) for c in passed) for k in LABELS},
            "passed_checks": sum(sum(c["checks"].values()) for c in passed),
            "medians": {
                k: statistics.median(r[k] for r in group)
                if all(r[k] is not None for r in group)
                else None
                for k in ("upstream_ns", "before_ns", "output", "reasoning")
            },
        }
    return result


def compare(rows, order=ORDER, control="auto"):
    if [[r["rep"], r["arm"]] for r in rows] != order:
        raise ValueError("incomplete or reordered receipt")
    totals = aggregate(rows)
    base = totals[control]
    times = {(r["rep"], r["arm"]): r["upstream_ns"] for r in rows}
    for arm, stats in totals.items():
        if arm == control:
            continue
        issues = []
        if (
            base["observed"] != 3
            or stats["observed"] != 3
            or base["medians"]["before_ns"] is None
            or stats["medians"]["before_ns"] is None
        ):
            issues.append("missing")
        if stats["changed"] != 3:
            issues.append("application")
        if (
            any(stats["scope"][k] < base["scope"][k] for k in LABELS)
            or stats["passed_checks"] < base["passed_checks"]
        ):
            issues.append("coverage")
        for k in ("upstream_ns", "reasoning"):
            if stats["medians"][k] * 5 > base["medians"][k] * 4:
                issues.append(k)
        stats["faster"] = sum(times[i, arm] < times[i, control] for i in range(1, 4))
        if stats["faster"] < 2:
            issues.append("paired time")
        stats["rejected_by"] = issues
        stats["candidate"] = not issues
    return totals


def observation(folder, rep, arm, frozen):
    log = folder / "meter.jsonl"
    (meter,) = read_lines(log)
    starts = log.with_suffix(".starts")
    assert read_lines(starts) == [{"id": meter["id"], "index": 1}]
    assert meter["route"] == frozen["route"] and meter["model"] == frozen["model"]
    assert meter["index"] == 1 and meter["turn"] == 2 and meter["streamed"]
    item = {
        "rep": rep,
        "arm": arm,
        "meter": sha(log),
        "starts": sha(starts),
        **metrics(meter),
    }
    assert item["output"] <= frozen["output"]
    return meter, item


def review(source, folder, cli, cfg, interpreter):
    frozen, _, _ = plan(source, cli, cfg)
    assert sha(folder / "plan.json") == sha(REG)
    assert sha(folder / "amendment.json") == sha(AMEND)
    amend = read(AMEND)
    assert frozen == amend["plan"]
    rows = []
    charges = []
    for rep, arm in ORDER:
        slot = folder / f"{rep}-{arm}"
        meter, item = observation(slot, rep, arm, frozen)
        charges.append(meter)
        target = slot / "proposals.json"
        if (rep, arm) == (1, "auto"):
            assert not target.exists() and item["meter"] == amend["first"]
            item.update(proposals=None, application=None, coverage=None)
        else:
            calls = read(target)
            assert [c["name"] for c in calls] == item["calls"]
            if arm in ARMS[1:]:
                assert all(c["name"] == arm for c in calls)
            if meter["status"] == "completed":
                result, coverage = verify(calls, cli, cfg, interpreter)
            else:
                result, coverage = (
                    {"applied": False, "reason": "incomplete", "files": []},
                    None,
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
        "amendment": sha(AMEND),
        "review": sha(Path(__file__)),
        "verifier_python": sha(interpreter.resolve()),
        "ledger": sha(ledger),
        "estimated_usd": cost,
        "rows": rows,
        "summary": compare(rows),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    source, folder, cli, cfg, interpreter, out = map(Path, sys.argv[1:])
    data = review(source, folder, cli, cfg, interpreter)
    save(out, data)
    print(json.dumps(data["summary"], indent=2))
