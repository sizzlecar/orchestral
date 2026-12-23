"""Continue an exclusive serial handoff with one worker per independent terminal task."""

import argparse
import fcntl
import json
import os
import tempfile
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import terminal_trials as frozen

# isort: split
# The frozen runner sets up the shared native evaluator import path.
from parallel_schedule import chronological


def layout(meta, key, prefix):
    order = meta["order"]
    if prefix % 3 or not 0 < prefix < len(order):
        raise ValueError("handoff requires whole completed rotations")
    groups = defaultdict(list)
    for i, (slot, _, _) in enumerate(order):
        groups[slot].append(i)
    return {
        "plan": key,
        "serial": prefix,
        "claim": frozen.identify(meta, key, prefix)[0],
        "lanes": list(groups.values()),
    }


def read(path):
    return json.loads(path.read_text())


def check_handoff(root, meta, key, record):
    prefix = record["serial"]
    expected = layout(meta, key, prefix)
    if (
        any(record[k] != v for k, v in expected.items())
        or read(root / "plan.json") != meta
    ):
        raise ValueError("different plan or handoff")
    start = read(root / "start.json")
    if start["sha256"] != key or not start["time"] <= record["time"] <= time.time():
        raise ValueError("invalid initial deadline")
    if (root / "stop.json").exists() or (root / "summary.json").exists():
        raise ValueError("campaign stopped or complete")
    names = [frozen.identify(meta, key, i)[0] for i in range(prefix + 1)]
    if {p.name for p in root.glob("trial-*")} != set(names) or any(
        (root / names[-1]).iterdir()
    ):
        raise ValueError("the next slot must be exclusively claimed and empty")
    summary = frozen.reconcile(root, meta, key, prefix)
    for job, row in zip(names[:prefix], summary["trials"], strict=True):
        if read(root / job / "checked.json") != row:
            raise ValueError("unverified serial prefix")
    return start["time"] + meta["wall_seconds"]


def requests(path):
    calls = sorted(frozen.read_lines(path / "meter.jsonl"), key=lambda r: r["index"])
    return [r for r in calls if "reserved_usd" in r]


def check_charges(path, cap):
    calls = requests(path)
    if not 0 < len(calls) <= frozen.REQUESTS:
        raise ValueError("missing calls or request cap exceeded")
    ids = {c["id"] for c in calls}
    with (path.parent / "ledger.jsonl").open() as stream:
        fcntl.flock(stream, fcntl.LOCK_SH)
        events = [row for row in map(json.loads, stream) if row["id"] in ids]
    return frozen.ledger_check(events, calls, cap)


def audit(root, meta, key, record):
    """Prove the chronological ledger first. Never replace it with the serial view."""
    ledger = frozen.read_lines(root / "ledger.jsonl")
    by_position, windows, jobs = [], {}, []
    for i in range(len(meta["order"])):
        job, _, _ = frozen.identify(meta, key, i)
        path = root / job
        jobs.append(path)
        by_position.append(requests(path))
        if i < record["serial"]:
            windows[i] = (
                int(path.stat().st_birthtime * 1e9),
                (path / "checked.json").stat().st_mtime_ns,
            )
        else:
            window = read(path / "window.json")
            if window["index"] != i or window["plan"] != key:
                raise ValueError("invalid trial window")
            windows[i] = window["start_ns"], window["end_ns"]
    rows = chronological(ledger, by_position, record["lanes"], windows, meta["usd_cap"])
    if len(rows) > meta["request_cap"]:
        raise ValueError("request cap exceeded")
    spent = frozen.ledger_check(ledger, rows, meta["usd_cap"])
    # The frozen serial checker expects contiguous trials. Preserve the order of
    # every actual event within each trial in a disposable, explicitly grouped
    # view, after checking the real global exposure at every event above.
    with tempfile.TemporaryDirectory() as tmp:
        view = Path(tmp)
        with (view / "ledger.jsonl").open("x") as log:
            for path, paid in zip(jobs, by_position, strict=True):
                (view / path.name).symlink_to(path, target_is_directory=True)
                ids = {r["id"] for r in paid}
                for event in ledger:
                    if event["id"] in ids:
                        print(json.dumps(event), file=log)
        summary = frozen.reconcile(view, meta, key, len(jobs))
    if summary["requests"] != len(rows) or abs(summary["estimated_usd"] - spent) > 1e-8:
        raise ValueError("projection differs from actual charges")
    summary["ledger_sha256"] = frozen.sha256(root / "ledger.jsonl")
    summary["handoff_sha256"] = frozen.sha256(root / "handoff.json")
    summary["estimated_usd"] = spent
    return summary


def execute(args):
    root = args.output.resolve()
    key = args.sha256
    meta = frozen.read_plan(args.plan, key)
    record = read(root / "handoff.json")
    prompts = {}
    for slot, task in meta["inventory"]["qualified"].items():
        folder = args.tasks if task["name"] == slot else args.reserves
        prompt = frozen.Task((folder / task["name"]).resolve()).instruction
        if frozen.digest(prompt) != task["instruction_sha256"]:
            raise ValueError("changed terminal prompt")
        prompts[slot] = prompt
    if not args.live:
        print(json.dumps(layout(meta, key, record["serial"])))
        return
    if args.live != frozen.sha256(root / "handoff.json"):
        raise ValueError("handoff changed")
    deadline = check_handoff(root, meta, key, record)
    secret = frozen.provider_key()
    frozen.write(
        root / "parallel.json",
        {
            "runner": frozen.sha256(Path(__file__)),
            "handoff": args.live,
            "deadline": deadline,
        },
    )
    stopped = threading.Event()

    def lane(positions):
        try:
            for i in positions:
                if i < record["serial"]:
                    continue
                if stopped.is_set():
                    return
                job, task, _ = frozen.identify(meta, key, i)
                timeout = (
                    sum(
                        task[k]
                        for k in (
                            "agent_seconds",
                            "verification_seconds",
                            "build_seconds",
                        )
                    )
                    + 240
                )
                if time.time() + timeout > deadline:
                    raise ValueError(
                        "insufficient time under original campaign deadline"
                    )
                path = root / job
                if i != record["serial"]:
                    path.mkdir(mode=0o700)
                start = time.time_ns()
                slot = meta["order"][i][0]
                with frozen.serving(
                    frozen.Meter(
                        0,
                        secret,
                        frozen.MODEL,
                        path / "meter.jsonl",
                        root / "ledger.jsonl",
                        meta["usd_cap"],
                        meta["limits"],
                        [prompts[slot]],
                    )
                ) as meter:
                    result = frozen.remote_trial(
                        args.host,
                        args.remote,
                        meter.server_port,
                        job,
                        "terminal_trials",
                        [key, str(i)],
                        timeout,
                    )
                frozen.write(path / "result.json", result)
                if (
                    meter.exhausted
                    or result["job"] != job
                    or result["index"] != i
                    or result["plan"] != key
                    or result["order"] != meta["order"][i]
                ):
                    raise ValueError("budget exhaustion or mismatched trial")
                frozen.write(
                    path / "window.json",
                    {
                        "index": i,
                        "plan": key,
                        "start_ns": start,
                        "end_ns": time.time_ns(),
                    },
                )
                spent = check_charges(path, meta["usd_cap"])
                print("received", i, job, spent, flush=True)
        except BaseException:
            stopped.set()
            raise

    with ThreadPoolExecutor(max_workers=len(record["lanes"])) as pool:
        list(pool.map(lane, record["lanes"]))
    summary = audit(root, meta, key, record)
    for i, row in enumerate(summary["trials"]):
        path = root / frozen.identify(meta, key, i)[0] / "checked.json"
        if i >= record["serial"]:
            frozen.write(path, row)
        elif read(path) != row:
            raise ValueError("inconsistent serial receipt")
    frozen.write(root / "summary.json", summary)
    print(
        "reconciled",
        len(summary["trials"]),
        summary["requests"],
        summary["estimated_usd"],
    )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("host", "remote", "sha256"):
        parser.add_argument(name)
    for name in ("plan", "tasks", "reserves", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--live", help="confirmed digest of exclusive handoff file")
    execute(parser.parse_args())
