"""Reconcile both frozen scratch trials without dispatching proposals."""

import json
import re
import sys
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha
from meter import PRICES, digest, quote, reservation
from native_evidence import ledger_check
from score import read_lines

PLANS = {
    "choice": "4294b262fd1b31e4fa7a211098c8b44a87d2a75e5f5fbe9f1d2014bc3500f974",
    "environment": "6731766963a0d4bd7a2b6c0c2ed943e7cd09476972b271452eaa8bd01c859f95",
}
RESULTS = {
    "choice": "b0243a38880cd52fc925a72599bd16e17cc5eb6eeea251db7417d574c8bb5151",
    "environment": "48ee6dc947d8c204b449d9efc3dfd89f58f389606182ca9f7cca1e41c9fba252",
}
OLD = "2a85a3c2c0ea1e148255cfb128f59f4b7acd7b5efa9bd12f583d13a09051f023"


def controls(path):
    assert sha(path) == OLD
    data = read(path)
    assert data["driver"] == sha(HERE / "scratch_sandbox.py")
    modes = ["default", "explicit", "flag"]
    assert list(data["modes"]) == modes
    rows = data["results"]
    assert [r["mode"] for r in rows] == modes * 5
    for row in rows:
        denied = row["sandbox_denial"]
        assert row["exit"] == int(denied)
        assert row["private_write_read_and_remove"] is (not denied)
    return {
        "revision": "72b101a1",
        "archive_sha256": OLD,
        "cli_sha256": data["cli"],
        "driver_sha256": data["driver"],
        "per_mode": 5,
        "private_write_read_and_remove": {
            m: sum(r["private_write_read_and_remove"] for r in rows if r["mode"] == m)
            for m in modes
        },
        "sandbox_denials": {
            m: sum(r["sandbox_denial"] for r in rows if r["mode"] == m) for m in modes
        },
    }


def classify(case, status, proposals):
    # Syntax in these pinned samples only. This is not a general shell parser.
    if status == "incomplete":
        assert [p["name"] for p in proposals] == ["apply_patch"]
        return "incomplete_patch"
    assert status == "completed"
    if [p["name"] for p in proposals] != ["exec_command"]:
        return "other_completed"
    cmd = json.loads(proposals[0]["arguments"])["cmd"]
    templates = re.findall(r"\$\(mktemp -d([^)]*)\)", cmd)
    if not templates or not all(
        re.fullmatch(r' "(?:\$TMPDIR|\$\{TMPDIR:-/tmp\})/[\w.-]*XXXXXX"', t)
        for t in templates
    ):
        return "bare" if templates and not any(templates) else "other_shell"
    if case == "diagnosis":
        verbs = {
            match[1]
            for line in re.split(r";|\n|&&", cmd)
            if (
                match := re.fullmatch(
                    r"\s*(?:(?:\./)?target/debug/rule-view|cargo run)\s+.*\s(list|audit --json)\s*",
                    line,
                )
            )
        }
        ok = verbs == {"list", "audit --json"}
    else:
        var = re.search(r"(\w+)=\$\(mktemp -d ", cmd)
        if var is None:
            return "other_shell"
        target = '"$' + var[1] + '"'
        ok = all(
            s in cmd
            for s in (
                f"git -C {target} init -q",
                f"git -C {target} symbolic-ref --short HEAD",
                f"rm -rf {target}",
            )
        )
    return "hit" if ok else "other_shell"


def audit(folder, plan, rows):
    kind = folder.name
    archive = folder / "results.json"
    assert sha(archive) == RESULTS[kind]
    data = read(archive)
    assert data["plan"] == PLANS[kind]
    for name, expected in plan["scripts"].items():
        assert sha(HERE / name) == expected
    scores = {k: {"current": [], "hint": []} for k in ("diagnosis", "clean")}
    billed = []
    for key, trial in zip(plan["order"], data["trials"], strict=True):
        case, rep, arm = key
        work = folder / f"{case}-{rep}-{arm}"
        (row,) = read_lines(work / "meter.jsonl")
        proposals = read(work / "proposals.json")
        assert trial == {
            "case": case,
            "rep": rep,
            "arm": arm,
            "status": row["status"],
            "calls": [p["name"] for p in proposals],
            "usage": row["usage"],
            "ms": row["ms"],
            "usd": row["estimated_usd"],
            "proposals": sha(work / "proposals.json"),
            "meter": sha(work / "meter.jsonl"),
        }
        assert row["calls"] == trial["calls"]
        assert read_lines(work / "meter.starts") == [{"id": row["id"], "index": 1}]
        assert row["index"] == row["turn"] == 1 and row["http_status"] == 200
        assert row["current_prompt"] and row["continuity"]
        assert not row.get("rejected") and not row.get("disconnected")
        model, limit = plan["model"], plan["output"]
        assert row["model"] == row["requested_model"] == model
        assert tuple(row["rates"]) == PRICES[model]
        assert row["reserved_usd"] == reservation(model, limit)
        assert row["estimated_usd"] == quote(model, row["usage"])
        assert row["usage"]["output_tokens"] <= limit
        if row["status"] == "incomplete":
            assert row["usage"]["output_tokens"] == limit
        # Check paired request and schema byte deltas against the registered edit.
        extra = len(json.dumps(plan["hint"]).encode()) - 2 if arm == "hint" else 0
        assert row["tool_bytes"] == 8798 + (extra if kind == "choice" else 0)
        assert row["request_bytes"] == (51355 if case == "diagnosis" else 10513) + extra
        if case == "clean":
            assert row["user_digests"] == [digest(plan["transfer"])]
        else:
            assert row["user_digests"] == [
                "a1bce0f30818c24fffaa1b24a9eb1d81a4f44d028f64d68b539ec4af5cec72c0"
            ]
        batch = scores[case][arm]
        assert rep == len(batch) + 1
        batch.append(classify(case, row["status"], proposals))
        billed.append(row)
    spent = ledger_check(read_lines(folder / "ledger.jsonl"), billed, plan["cap"])
    assert spent == data["spent"]
    rows.extend(billed)
    hits = {
        case: {arm: items.count("hit") for arm, items in arms.items()}
        for case, arms in scores.items()
    }
    diag = hits["diagnosis"]
    gates = {
        "diagnosis_at_least_4_of_5": diag["hint"] >= 4,
        "diagnosis_gain_at_least_2": diag["hint"] - diag["current"] >= 2,
        "clean_3_of_3": hits["clean"]["hint"] == 3,
    }
    return {
        "plan_sha256": PLANS[kind],
        "results_sha256": RESULTS[kind],
        "ledger_sha256": sha(folder / "ledger.jsonl"),
        "requests": len(billed),
        "estimated_usd": round(spent, 12),
        "by_repetition": scores,
        "hits": hits,
        "proposal_gates": gates,
        "proposal_gates_met": all(gates.values()),
    }


def review(root):
    plans = {}
    for name, identity in PLANS.items():
        path = root / name / "plan.json"
        assert sha(path) == identity
        plans[name] = read(path)
    a, b = plans.values()
    assert b["prior"] == PLANS["choice"]
    for key in a.keys() - {"tools", "hint", "scripts"}:
        assert a[key] == b[key]
    for case in ("diagnosis", "clean"):
        assert a["tools"][case + "-current"] == b["tools"][case + "-current"]
    rows = []
    studies = {k: audit(root / k, p, rows) for k, p in plans.items()}
    assert len(rows) == 32
    for key in ("id", "response_id", "provider_request_id"):
        assert len({r[key] for r in rows if r[key]}) == len(rows)
    return {
        "scope": "Static next-action review only. No model proposals were run. Byte counts do not prove identical request bodies. Separate archived shell controls used fixed commands.",
        "scoring": "One completed shell proposal with an explicit TMPDIR template. Diagnosis also needs both CLI operations. Clean checks initialization, branch display and cleanup. Incomplete patches remain misses.",
        "review_sha256": sha(Path(__file__)),
        "model": a["model"],
        "effort": a["effort"],
        "max_output": a["output"],
        "cap_usd_per_study": a["cap"],
        "source_plan_sha256": a["source"],
        "controls": controls(root / "scratch-old.json"),
        "studies": studies,
        "total": {
            "unique_requests": len(rows),
            "incomplete": sum(r["status"] == "incomplete" for r in rows),
            "completed_non_shell": sum(
                r["status"] == "completed" and r["calls"] != ["exec_command"]
                for r in rows
            ),
            "input_tokens": sum(r["usage"]["input_tokens"] for r in rows),
            "output_tokens": sum(r["usage"]["output_tokens"] for r in rows),
            "estimated_usd": round(sum(r["estimated_usd"] for r in rows), 12),
        },
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    source, output = map(Path, sys.argv[1:])
    save(output, review(source))
