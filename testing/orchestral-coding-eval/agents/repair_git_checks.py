"""Count observed Git checks on the same non-repository repair fixtures, by version."""

import sys
from dataclasses import replace
from pathlib import Path

from action_trace import executions, load
from exercise_receipts import read
from exercises import HERE, save, sha
from response_rounds import matched
from score import calls_in_order

SOURCES = {
    "2026-12-25-interface-repairs": "entry",
    "2026-12-25-runtime-candidate": "distribution/entry",
    "2026-12-25-candidate-native-two": "distribution/refreshed/pair",
    "2026-12-26-build-script-pair": None,
}
COMMANDS = {
    "git diff -- app.py logic.py test_app.py",
    "git status --short",
    "git diff -- app.py logic.py test_app.py && git status --short",
}


def inspect(folder, client, report):
    log = folder / "meter/turn-1.jsonl"
    assert (
        sha(log) == report["journal"]
        and sha(folder / "final.json") == report["submission"]
    )
    records = calls_in_order(log)
    actions = load(folder, client, 1, expand_artifacts=False)
    if report["exit"] == "timeout":
        assert (
            records[-1].get("disconnected")
            and records[-1]["calls"] == report["unobserved"]
        )
        records = records[:-1]
    assert report["calls"] == [r["calls"] for r in records]
    steps = [
        replace(a, start=r["index"], end=r["index"])
        for _, r, batch in matched(records, actions)
        for a in batch
    ]
    hits = []
    for c in executions(steps):
        if c.command not in COMMANDS:
            continue
        r = records[c.start - 1]
        assert r["index"] == c.start
        hits.append(
            {
                "command": c.command,
                "exit": c.exit_code,
                "round": c.start,
                "request_ms": r["ms"],
                "batch_size": len(r["calls"]),
                "after_verified": bool(
                    report["verified_round"] and c.start > report["verified_round"]
                ),
            }
        )
    return {"exit": report["exit"], "observed_requests": len(records), "hits": hits}


def audit(root, latest):
    results = {}
    for stem, relative in SOURCES.items():
        folder = root / relative if relative else latest
        path = HERE.parent / ("reports/" + stem + ".json")
        data = read(path)
        report = data.get("native", data)
        assert sha(folder / "plan.json") == report.get(
            "plan_sha", report.get("registration")
        )
        groups = (
            report["rows"] if relative else {"quote": report["cases"]["quote"]["rows"]}
        )
        cases = {}
        for case, arms in groups.items():
            cases[case] = {
                arm: inspect(
                    folder / "live" / case / arm,
                    "orch" if arm in ("updated", "prior") else arm,
                    row,
                )
                for arm, row in arms.items()
            }
        results[stem] = {"source": sha(path), "cases": cases}
    return {
        "scope": "Four sets of non-Git development workspaces. Only listed command forms on matched receipts. Timeout prefixes kept separate. Request duration includes upstream and network, not tool execution.",
        "driver": sha(Path(__file__)),
        "commands": sorted(COMMANDS),
        "reports": results,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[3]), audit(Path(sys.argv[1]), Path(sys.argv[2])))
