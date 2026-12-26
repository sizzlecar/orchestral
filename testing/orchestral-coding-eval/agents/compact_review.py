"""Replay on clean workspaces, then attach the independent results to reconciled events."""

import json
import sys
from pathlib import Path

from action_trace import executions, load
from compact_trial import CHECK, NAME, TASK, activate
from exercise_receipts import collect, read
from exercises import HERE, save, sha
from meter import digest
from native_evidence import final_text
from public_python import probe
from report_triplet import measure
from score import calls_in_order
from workload_rotation_review import intervals, require_runtime

REG = "2caaf9786a523ffb93755259d94f442fc5419cc9a729a68ccc3b560ccb72a566"


def checks(folder, dest):
    dest.mkdir()
    records = {}
    for key, code in (("cli", CHECK), ("suite", HERE / "checks/node_tests")):
        log = dest / (key + ".log")
        stats = probe(folder, TASK, log, code)
        require_runtime(log)
        observed = json.loads(log.read_bytes().splitlines()[0])
        if key == "cli":
            assert len(observed) == 14 and stats["behavior"] == all(observed.values())
        records[key] = {**stats, "observed": observed}
    return records


def review(root, dest):
    activate()
    reg = read(root / "registration.json")
    assert sha(root / "registration.json") == REG and reg["task"] == TASK
    assert sha(Path("/opt/homebrew/bin/node")) == reg["node"]
    live = root / "live"
    plan = read(live / "plan.json")
    c = plan["campaign"]
    assert c["settings"]["32"] == sha(root / "settings.json") == reg["settings"]
    assert c["config"]["32"] == sha(live / "config-32.yaml")
    assert [c["usd_cap"], c["seconds"]] == [reg["cap"], reg["seconds"]]
    assert [plan["order"], plan["limits"][NAME]] == [reg["order"], reg["limits"]]
    assert sha(live / "ledger.jsonl") == sha(root / "ledger.jsonl")
    assert all(sha(HERE / k) == v for k, v in reg["sources"].items())
    data = collect(live)
    assert data["metering_complete"] and data["clients"] == reg["clients"]
    assert data["contract"]["model"] == reg["model"]
    assert data["contract"]["reasoning"] == reg["effort"]
    for row in data["attempts"]:
        client = row["client"]
        folder = live / f"{NAME}-1-{client}"
        meter = folder / "meter"
        assert read(meter / "manifest.json")["route"] == reg["route"]
        turn = folder / "turn-1"
        calls = calls_in_order(meter / "turn-1.jsonl")
        row.update(
            upstream_ms=measure(calls),
            gap_ms=intervals(calls),
            tools=[r["calls"] for r in calls],
            delta=sha(turn / "delta.json"),
            files=sorted(read(turn / "delta.json")),
            reply=digest(final_text(client, (turn / "stdout.txt").read_text())),
            commands=[
                {
                    "command": digest(cmd.command),
                    "exit": cmd.exit_code,
                    "tool_error": cmd.tool_error,
                    "output": digest(cmd.stdout),
                    "stderr": digest(cmd.stderr),
                }
                for cmd in executions(load(folder, client, 1))
            ],
            checks=checks(folder, dest / client),
        )
    data.update(
        registration=REG,
        design=reg,
        ledger=sha(root / "ledger.jsonl"),
        python=sys.version.split()[0],
        interpreter=sha(Path(sys.executable).resolve()),
        reviewers={
            k: sha(HERE / k)
            for k in (
                "compact_review.py",
                "checks/node_tests/check.py",
                "action_trace.py",
                "report_triplet.py",
                "workload_rotation_review.py",
            )
        },
    )
    return data


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    source, output = map(Path, sys.argv[1:])
    output.mkdir()
    save(output / "review.json", review(source.resolve(), output.resolve()))
