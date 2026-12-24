"""Audit and resume the two preregistered serial trials interrupted by one host sleep.

Run with the original frozen agents directory first on sys.path. Only the
unissued suffix and the interrupted block can run, once per original ledger.
"""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from a_campaign import CATALOG, REPEATS, design, rotation, settings
from a_receipts import read, stopped
from a_replacement import attempt_dir
from exercises import HERE, save, sha
from interrupted_rotation import remaining
from native_evidence import ledger_check
from recovered_rotation import check_group, check_window, derive
from score import calls_in_order, read_lines, turn_paths

SLEEP, WAKE = 1798121474, 1798122265
POWER_LOG = "dfb78d14981ff2421f364f13d885319e9d73b3b53516d2240fd62a7b4ff8ef71"
LOCKS = {
    "dev": (
        "2b50c03f3b15b309ec9bddaadd393e19ed6e5b7005f95749f33f16ec18d9d20b",
        "f2c3d6a266dee4f7e2b330dff7aa6b0da46dd1f8aa4fca06f35b07d3eb44eabc",
        ("TimeoutError", "gaierror", None),
    ),
    "A": (
        "031ce632918e6ad6bacc3bd6ed9a16dd959415472281db5b73a8a2b2deadac2e",
        "c140c2b33106a87e512ed6d306d6d8a4906827fb8c4313458b76e4060a256fc0",
        ("OSError", "gaierror", "OSError"),
    ),
}


def trace_failure(path, holds, errors):
    starts = read_lines(path.with_suffix(".starts"))
    rows = calls_in_order(path)
    if len(holds) != len(errors) or len(rows) != sum(err is not None for err in errors):
        raise ValueError("wrong reservation or receipt count")
    for i, (event, error) in enumerate(zip(holds, errors), 1):
        if (
            event["phase"] != "reserve"
            or event["usd"] <= 0
            or {"id": event["id"], "index": i} != starts[i - 1]
        ):
            raise ValueError("unmatched start")
        if error is None:
            continue
        row = rows[i - 1]
        if (
            row["id"] != event["id"]
            or row["index"] != i
            or row.get("rejected") != error
            or row.get("delivered") is not False
            or row.get("provider_request_id")
            or row.get("http_status")
            or row["reserved_usd"] != event["usd"]
        ):
            raise ValueError("unexpected response")
    if len(starts) != len(errors):
        raise ValueError("unexpected request count")


def audit(kind, root, registered, directory):
    lock, ledger_sha, errors = LOCKS[kind]
    ledger = directory / f"{kind}-ledger.jsonl"
    plan = read(registered)
    if (
        sha(registered) != lock
        or sha(ledger) != ledger_sha
        or sha(directory / "power.log") != POWER_LOG
        or read(root / "plan.json") != plan
        or read(root / "exit.json") != {"runner_exit": 1}
    ):
        raise ValueError("unregistered interruption")
    stop = stopped(root / "jobs", plan, ledger)["stop"]
    n = stop["completed"]
    order = plan["order"]
    tail = remaining(order, plan["clients"], n)
    if (
        tail != order[n:]
        or stop["denied"]
        or stop["interrupted_request_starts"] != len(errors)
    ):
        raise ValueError("not a first-client interruption")
    folders = [attempt_dir(root, plan, entry) for entry in order[: n + 1]]
    failed = folders[-1]
    path = failed / "meter/turn-1.jsonl"
    timestamps = path.with_suffix(".starts").stat()
    if (
        turn_paths(failed) != [path]
        or not (
            timestamps.st_birthtime
            < SLEEP
            < WAKE
            <= timestamps.st_mtime
            <= (failed / "result.json").stat().st_mtime
        )
        or read(failed / "result.json")["status"] != "infrastructure_error"
    ):
        raise ValueError("invalid incident window")
    events = read_lines(ledger)
    holds = events[-len(errors) :]
    trace_failure(path, holds, errors)
    paid = []
    for folder in folders[:-1]:
        for p in turn_paths(folder):
            rows = [row for row in calls_in_order(p) if "reserved_usd" in row]
            if read_lines(p.with_suffix(".starts")) != [
                {"index": r["index"], "id": r["id"]} for r in rows
            ]:
                raise ValueError("incomplete prior trial")
            paid.extend(rows)
    spent = ledger_check(events[: -len(errors)], paid, plan["usd_cap"])
    reserved = sum(r["usd"] for r in holds)
    if (
        len(paid) + len(holds) != stop["request_starts"]
        or spent + reserved > plan["usd_cap"]
        or len({e["id"] for e in events}) != stop["request_starts"]
    ):
        raise ValueError("incomplete budget history")
    tasks = {
        t["id"]: 1 + int(t.get("inspect_first", False)) for t in read(CATALOG)["tasks"]
    }
    ceiling = stop["request_starts"] + plan["limits"][1] * sum(
        tasks[t] for t, _, _ in tail
    )
    if ceiling > plan["max_requests"]:
        raise ValueError("not enough requests left")
    return {
        "registration": lock,
        "ledger": ledger_sha,
        "power": POWER_LOG,
        "stop": stop,
        "results": [sha(d / "result.json") for d in folders],
        "interruption": tail[0],
        "errors": list(errors),
        "known_usd": round(spent, 10),
        "held_usd": round(reserved, 10),
        "total_usd": None,
        "ceiling": ceiling,
        "recovery_order": tail,
    }


def partitions(plan, tail):
    """Finish the interrupted task, then rotate the untouched full tasks together."""
    current = tail[0][0]
    k = next((i for i, row in enumerate(tail) if row[0] != current), len(tail))
    return [part for part in (tail[:k], tail[k:]) if part]


def local_plan(plan, group, seconds):
    tasks = list(dict.fromkeys(t for t, _, _ in group))
    if len(tasks) == 1:
        return derive(plan, group, {"order": group, "remaining_seconds": seconds})
    arms = [arm for _, _, arm in group[: len(plan["clients"])]]
    if (
        set(arms) != set(plan["clients"])
        or rotation(tasks, arms) != group
        or not 0 < seconds < plan["wall_seconds"]
    ):
        raise ValueError("not a consecutive original rotation")
    return {
        **plan,
        "order": group,
        "tasks": tasks,
        "clients": {a: plan["clients"][a] for a in arms},
        "wall_seconds": seconds,
    }, REPEATS


def main(kind, runner, current, original, registered, directory, repo, live=False):
    proof = audit(kind, original, registered, directory)
    plan = read(registered)
    baseline = current.with_name("baseline.json") if kind == "dev" else None
    if (
        design(
            runner, current, baseline, **({"behavior_repair": True} if baseline else {})
        )
        != plan
        or subprocess.check_output(
            [runner, "suite-digest"], text=True, timeout=15
        ).strip()
        != plan["suite"]
    ):
        raise ValueError("original execution environment changed")
    _, _, paths = settings(current, baseline)
    configs = {}
    for arm, path in paths.items():
        config = read(original / (arm + ".json"))
        name = "orch" if arm == "baseline" else arm
        expected = [
            sys.executable,
            "-B",
            str(HERE / "native.py"),
            "launch",
            str(path),
            name,
            "{config}",
            "{session_id}",
            "{prompt}",
        ]
        if config != {
            "name": arm,
            "model": plan["model"],
            "requests_per_turn": plan["limits"][1],
            "argv": expected,
        }:
            raise ValueError("changed launch configuration")
        configs[arm] = config
    groups = partitions(plan, proof["recovery_order"])
    for group in groups:
        local_plan(plan, group, 1)
    print(
        json.dumps(
            {k: v for k, v in proof.items() if k not in ("results", "recovery_order")}
        ),
        flush=True,
    )
    if not live:
        return
    from native import provider_key

    if not provider_key():
        raise ValueError("missing key")
    start = (original / "plan.json").stat().st_mtime
    deadline = start + plan["wall_seconds"]
    ledger = current.with_name("ledger.jsonl")
    if sha(ledger) != proof["ledger"] or time.time() >= deadline:
        raise ValueError("closed ledger or deadline")
    output = original.parent / "sleep-recovery"
    if any((p / ".git").exists() for p in output.parents):
        raise ValueError("use a private trial directory")
    output.mkdir()
    save(output / "incident.json", proof)
    controls = output / "settings"
    controls.mkdir()
    for path in set(paths.values()) | {ledger}:
        shutil.copyfile(path, controls / path.name)
    ledger = controls / ledger.name
    for arm, config in configs.items():
        config["argv"][4] = str(controls / paths[arm].name)
        save(output / (arm + ".json"), config)
    prefix = ledger.read_bytes()
    for i, group in enumerate(groups):
        folder = output / str(i)
        folder.mkdir()
        launched = time.time()
        seconds = int(deadline - launched) - 5
        local, repeats = local_plan(plan, group, seconds)
        reg = {
            "original": proof["registration"],
            "ledger_before": hashlib.sha256(prefix).hexdigest(),
            "order": group,
            "launched": launched,
            "remaining_seconds": seconds,
            "driver": sha(Path(__file__)),
        }
        save(folder / "recovery.json", reg)
        save(folder / "plan.json", local)
        cmd = [
            runner,
            "run",
            "--repo",
            repo,
            "--output",
            folder / "jobs",
            "--timeout-secs",
            str(plan["limits"][0]),
            "--warm-dependencies",
            "--repetitions",
            str(repeats),
            "--metered-stage-seconds",
            str(seconds),
        ]
        for name in local["tasks"]:
            cmd.extend(["--task", name])
        for arm in local["clients"]:
            cmd.extend(["--agent-config", output / (arm + ".json")])
        if ledger.read_bytes() != prefix or any(
            sha(controls / p.name) != sha(p) for p in paths.values()
        ):
            raise ValueError("changed ledger or settings")
        print("starting", kind, i, len(group), seconds, flush=True)
        result = subprocess.run(cmd, check=False)
        full = ledger.read_bytes()
        end = time.time()
        save(
            folder / "exit.json",
            {
                "runner_exit": result.returncode,
                "finished": end,
                "ledger_after": sha(ledger),
                "ledger_bytes": len(full),
            },
        )
        check_window(start, deadline, launched, seconds, end)
        if result.returncode or not full.startswith(prefix):
            raise ValueError("runner stopped or prior ledger changed")
        report = check_group(folder, local, repeats, CATALOG, full[len(prefix) :])
        save(folder / "report.json", report)
        prefix = full
        print("verified", kind, i, report["recorded"], flush=True)


if __name__ == "__main__":
    os.umask(0o077)
    if len(sys.argv) not in (8, 9) or sys.argv[8:] not in ([], ["--live"]):
        raise SystemExit(
            "KIND RUNNER SETTINGS ROTATION REGISTRATION INCIDENT_DIR REPO [--live]"
        )
    main(sys.argv[1], *map(Path, sys.argv[2:8]), live=len(sys.argv) == 9)
