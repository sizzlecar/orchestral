"""D06 single-rotation replay. Keep live verification distinct from offline behavior."""

import json
import sys
from pathlib import Path

from action_trace import executions, load
from checks.readme.check import count_success
from exercise_receipts import collect, read
from exercises import HERE, practice, save, sha
from extended_review import session_proof
from meter import digest
from native_evidence import final_text
from public_python import probe
from report_triplet import measure
from score import calls_in_order
from workload_rotation_review import intervals, require_runtime

REG = "e1c85643dd20270bd117f18d23c2e5eda6d5360fa6f238ac5a1d87bc7ff531b9"
TASK = practice.TASKS["D06"]


def checks(folder, dest):
    dest.mkdir()
    records = {}
    for key in ("original", "listener", "readme", "strict_json"):
        path = practice.HERE if key == "original" else HERE / "checks" / key
        log = dest / (key + ".log")
        stats = probe(folder, TASK, log, path)
        require_runtime(log)
        records[key] = stats
        if key == "readme" and stats["behavior"]:
            stats["passes"] = count_success(
                log.read_bytes().rstrip().rsplit(b"\n", 1)[0]
            )
        if key == "strict_json":
            [observations] = [
                s.removeprefix("Observations ")
                for s in log.read_text().splitlines()
                if s.startswith("Observations ")
            ]
            stats["observations"] = json.loads(observations)
    return records


def review(root, dest):
    reg = read(root / "registration.json")
    assert sha(root / "registration.json") == REG
    live = root / "live"
    plan = read(live / "plan.json")
    c = plan["campaign"]
    assert c["settings"]["32"] == sha(root / "settings.json") == reg["settings"]
    assert [c["usd_cap"], c["seconds"]] == [reg["cap"], reg["seconds"]]
    assert [plan["order"], plan["limits"]["D06"]] == [reg["order"], reg["limits"]]
    assert sha(live / "ledger.jsonl") == sha(root / "ledger.jsonl")
    assert all(sha(HERE / k) == v for k, v in reg["sources"].items())
    data = collect(live)
    assert data["metering_complete"] and data["clients"] == reg["clients"]
    assert data["contract"]["model"] == reg["model"]
    assert data["contract"]["reasoning"] == reg["effort"]
    sessions = set()
    for row in data["attempts"]:
        client = row["client"]
        folder = live / f"D06-1-{client}"
        meter = folder / "meter"
        assert read(meter / "manifest.json")["route"] == reg["route"]
        turn = folder / "turn-1"
        actions = load(folder, client, 1)
        calls = calls_in_order(meter / "turn-1.jsonl")
        row.update(
            session=session_proof(folder, TASK, read(folder / "result.json"), sessions),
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
                for cmd in executions(actions)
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
                "service_review.py",
                "checks/strict_json/check.py",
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
