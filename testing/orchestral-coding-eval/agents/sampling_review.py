"""Audit the recorded timing batches and blinded, unexecuted proposals."""

import argparse
import ast
import hashlib
import re
from pathlib import Path

import sampling_choice as choice
from action_trace import executions, load
from exercise_receipts import read
from exercise_stage import reconcile
from exercises import save, sha
from score import calls_in_order
from tool_footprint import wire
from workload_rotation_review import intervals

PLAN = "41912663fcf61af10523c462bc9ac6a73c0f8b199dc615816cf08e8179538b03"
DIRECT = "ea3d1505fce04d6bffec4e55e3f2a2e65cc20cb7d98f7d74e41a15e8696ffb9b"


def original(trials, name, batch):
    folder = trials / (name + "-current")
    (row,) = [
        r
        for r in read(choice.SOURCE)["attempts"]
        if r["name"] == name and r["client"] == "current"
    ]
    meter = folder / "meter/turn-1.jsonl"
    assert sha(meter) == row["meter"]
    (c,) = [
        c
        for c in executions(load(folder, "orch", 1))
        if c.start == batch and "timeit" in c.command
    ]
    assert c.exit_code == 0 and not c.tool_error and c.complete_output
    digest = lambda value: hashlib.sha256(value.encode()).hexdigest()
    (info,) = [r for r in row["observed"]["commands"] if r["cmd"] == digest(c.command)]
    assert info["stdout"] == digest(c.stdout)
    gap = intervals(calls_in_order(meter))[batch - 1]
    assert row["gap_ms"][batch - 1] == gap
    if name == "D11":
        assert (
            "number=100 if n==10000 else 10000,repeat=3" in c.command
            and "min(timeit.repeat(" in c.command
        )
        match = re.search(r"^10000 old ([0-9.]+)$", c.stdout, re.MULTILINE)
        seconds = float(match[1]) * 3
        count = 300
        lower = True
    else:
        assert "number=5 if label == 'large' else 10000, repeat=5" in c.command
        match = re.search(
            r"^large min/call: [0-9.]+ all: (\[[0-9., ]+\])$", c.stdout, re.MULTILINE
        )
        values = ast.literal_eval(match[1])
        assert len(values) == 5 and all(v > 0 for v in values)
        seconds = sum(values)
        count = 25
        lower = False
    assert 0 < seconds <= gap / 1000 + 0.001
    return {
        "name": name,
        "round": batch,
        "cmd": info["cmd"],
        "stdout": info["stdout"],
        "executions": count,
        "gap_ms": gap,
        "original_ms": round(seconds * 1000),
        "is_lower_bound": lower,
    }


def verdict(rows):
    order = choice.probe.schedule(
        [(k,) for k in ("D11", "D12", "fixed")], ["base", "pilot"]
    )
    assert [[r["case"], r["repetition"], r["arm"]] for r in rows] == order
    counts = {
        case: {
            arm: sum(
                r["classification"] == ("exact" if case == "fixed" else "single")
                for r in rows
                if (r["case"], r["arm"]) == (case, arm)
            )
            for arm in ("base", "pilot")
        }
        for case in ("D11", "D12", "fixed")
    }
    return counts, all(
        row["pilot"] >= 4 and row["pilot"] > row["base"]
        for row in (counts["D11"], counts["D12"])
    ) and counts["fixed"]["pilot"] == 5


def review(root, annotations):
    folder = root / "paired"
    assert (
        sha(root / "frozen/plan.json") == DIRECT and sha(folder / "plan.json") == PLAN
    )
    assert not (root / "live/ledger.jsonl").exists()
    plan = read(folder / "plan.json")
    assert plan == {**read(root / "frozen/plan.json"), "route": "loopback-connect"}
    assert plan["source"] == sha(choice.SOURCE) and plan["driver"] == sha(
        Path(choice.__file__)
    )
    assert plan["meter"] == sha(Path(choice.probe.__file__))
    report = read(folder / "report.json")
    assert all(report[k] == v for k, v in plan.items())
    marked = read(annotations)
    assert set(marked) == {
        t["proposal"] for t in report["trials"] if t["choice"] == "shell"
    }
    calls = []
    for row in report["trials"]:
        name = row["case"]
        dest = folder / f"{name}-{row['repetition']}-{row['arm']}"
        (call,) = calls_in_order(dest / "meter.jsonl")
        assert call["model"] == plan["model"] and call["route"] == plan["route"]
        usage = call["usage"]
        assert (row["input"], row["output"], row["cached"], row["usd"]) == (
            usage["input_tokens"],
            usage["output_tokens"],
            usage["input_tokens_details"]["cached_tokens"],
            call["estimated_usd"],
        )
        calls.append(call)
        digest = row["proposal"]
        proposal = read(folder / "proposals" / (digest + ".json"))
        assert hashlib.sha256(wire(proposal)).hexdigest() == digest
        assert row["choice"] == choice.label(proposal)
        if row["choice"] == "shell":
            category, note = marked[digest]
            assert (
                category in {"single", "repeated", "other", "unclear"} and note.strip()
            )
            row["classification"] = category
            row["note"] = note
        else:
            row["classification"] = row["choice"]
    total = reconcile(folder / "ledger.jsonl", calls, plan["usd_cap"])
    assert abs(total - report["estimated_usd"]) < 1e-9
    counts, passed = verdict(report["trials"])
    return {
        **report,
        "summary": counts,
        "accepted": passed,
        "plan": PLAN,
        "first_route": DIRECT,
        "ledger": sha(folder / "ledger.jsonl"),
        "reviewer": sha(Path(__file__)),
        "annotations": sha(annotations),
        "recorded": [
            original(root.parent / "trials", name, batch)
            for name, batch in (("D11", 3), ("D12", 4))
        ],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "annotations", "output"):
        parser.add_argument(name, type=Path)
    a = parser.parse_args()
    save(a.output, review(a.root, a.annotations))
