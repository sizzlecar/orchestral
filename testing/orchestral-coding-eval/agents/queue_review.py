"""Single D05 development rotation. Keep the published grader and stress test separate."""

import sys
from collections import Counter
from pathlib import Path

import documented_tests
from action_trace import executions, load
from exercise_receipts import collect, read
from exercises import HERE, practice, save, sha
from extended_review import session_proof
from meter import digest
from native_evidence import final_text
from public_python import probe
from report_triplet import measure
from score import calls_in_order
from workload_rotation_review import intervals, require_runtime

REG = "21aa2ec4b3bccd93c5530f9565d7091c5b5fd8356ebd47584c3f8af90ec73440"
TASK = practice.TASKS["D05"]


def checks(folder, dest):
    dest.mkdir()
    changed = read(folder / "turn-1/delta.json")
    records = {}
    for key, path in (("original", practice.HERE), ("burst", HERE / "checks/queue")):
        log = dest / (key + ".log")
        records[key] = probe(folder, TASK, log, path)
        require_runtime(log)
    stats, log = documented_tests.replay(
        folder,
        TASK,
        {
            "result": sha(folder / "result.json"),
            "delta": sha(folder / "turn-1/delta.json"),
            "excluded_pyc": sum(k.endswith(".pyc") for k in changed),
        },
    )
    path = dest / "docs.log"
    path.write_bytes(log)
    require_runtime(path)
    records["docs"] = {**stats, "transcript": sha(path)}
    return records


def review(root, dest):
    live = root / "live"
    reg = read(root / "registration.json")
    assert sha(root / "registration.json") == REG
    plan = read(live / "plan.json")
    c = plan["campaign"]
    assert c["settings"]["32"] == sha(root / "settings.json") == reg["settings"]
    assert c["usd_cap"] == reg["cap"] and c["seconds"] == reg["seconds"]
    assert plan["order"] == reg["order"] and plan["limits"]["D05"] == reg["limits"]
    assert sha(live / "ledger.jsonl") == sha(root / "ledger.jsonl")
    assert all(sha(HERE / k) == v for k, v in reg["sources"].items())
    data = collect(live)
    assert data["metering_complete"] and data["clients"] == reg["clients"]
    assert data["contract"]["model"] == reg["model"]
    assert data["contract"]["reasoning"] == reg["effort"]
    sessions = set()
    for row in data["attempts"]:
        client = row["client"]
        folder = live / f"D05-1-{client}"
        meter = folder / "meter"
        assert read(meter / "manifest.json")["route"] == reg["route"]
        result = read(folder / "result.json")
        row["session"] = session_proof(folder, TASK, result, sessions)
        turn = folder / "turn-1"
        actions = load(folder, client, 1)
        calls = calls_in_order(meter / "turn-1.jsonl")
        row.update(
            upstream_ms=measure(calls),
            gap_ms=intervals(calls),
            request_ms=[measure([r]) for r in calls],
            tools=[r["calls"] for r in calls],
            tool_errors=dict(Counter(a.tool for a in actions if a.error)),
            empty_polls=sum(
                a.tool == "write_stdin" and not a.args.get("chars") for a in actions
            ),
            delta=sha(turn / "delta.json"),
            files=sorted(read(turn / "delta.json")),
            reply=digest(final_text(client, (turn / "stdout.txt").read_text())),
            commands=[
                {
                    "digest": digest(cmd.command),
                    "exit": cmd.exit_code,
                    "error": cmd.tool_error,
                }
                for cmd in executions(actions)
            ],
            checks=checks(folder, dest / client),
        )
    data.update(
        registration=REG,
        design=reg,
        ledger=sha(root / "ledger.jsonl"),
        runtime={
            "python": sys.version.split()[0],
            "sha256": sha(Path(sys.executable).resolve()),
        },
        review_sources={
            k: sha(HERE / k)
            for k in (
                "checks/queue/check.py",
                "checks/readme/check.py",
                "queue_review.py",
                "exercise_receipts.py",
                "public_python.py",
                "action_trace.py",
                "extended_review.py",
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
