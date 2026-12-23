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


def original_deadline(root, meta, key, record):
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
    return start["time"] + meta["wall_seconds"]


def check_handoff(root, meta, key, record):
    deadline = original_deadline(root, meta, key, record)
    prefix = record["serial"]
    names = [frozen.identify(meta, key, i)[0] for i in range(prefix + 1)]
    if {p.name for p in root.glob("trial-*")} != set(names) or any(
        (root / names[-1]).iterdir()
    ):
        raise ValueError("the next slot must be exclusively claimed and empty")
    summary = frozen.reconcile(root, meta, key, prefix)
    for job, row in zip(names[:prefix], summary["trials"], strict=True):
        if read(root / job / "checked.json") != row:
            raise ValueError("unverified serial prefix")
    return deadline


def remote_inventory(root, key):
    """Collect only job names, receipt hashes and socket state on the worker."""
    if frozen.sha256(root / f"plan-{key}.json") != key:
        raise ValueError("wrong remote plan")
    receipts = {}
    for trial in root.glob("trial-*"):
        if trial.is_dir():
            (result,) = (trial / "trial").glob("*/result.json")
            receipts[trial.name] = frozen.sha256(result)
    return {
        "plan": key,
        "receipts": receipts,
        "open": sorted(p.name for p in root.glob("trial-*.sock")),
    }


def checkpoint(root, meta, key, record, remote):
    """A failed transport before launch is resumable. Never repeat a started job."""
    deadline = original_deadline(root, meta, key, record)
    old = read(root / "parallel.json")
    if (
        old["deadline"] != deadline
        or old["handoff"] != frozen.sha256(root / "handoff.json")
        or remote["plan"] != key
        or remote["open"]
    ):
        raise ValueError("active worker or changed campaign identity")
    completed, empty, receipts = set(), set(), {}
    rows, windows, streams = [], {}, []
    known = set()
    for lane in record["lanes"]:
        positions = []
        gap = False
        for i in lane:
            job, _, _ = frozen.identify(meta, key, i)
            known.add(job)
            path = root / job
            if not path.exists() or not any(path.iterdir()):
                if i < record["serial"]:
                    raise ValueError("missing serial prefix")
                if path.exists():
                    if gap:
                        raise ValueError("unexpected claim after a gap")
                    empty.add(i)
                gap = True
                continue
            if gap or not (path / "result.json").is_file():
                raise ValueError("noncontiguous or partially executed trial")
            trial = read(path / "result.json")
            if (
                trial["index"] != i
                or trial["order"] != meta["order"][i]
                or trial["job"] != job
                or trial["plan"] != key
                or not trial["receipt"]
            ):
                raise ValueError("trial identity changed")
            receipts[job] = trial["receipt"]
            if i < record["serial"]:
                end = (path / "checked.json").stat().st_mtime_ns
                start = (path / "meter.starts").stat().st_mtime_ns
                if read(path / "checked.json")["receipt"] != trial["receipt"]:
                    raise ValueError("prefix receipt differs")
            else:
                window = read(path / "window.json")
                if window["plan"] != key or window["index"] != i:
                    raise ValueError("wrong execution window")
                start, end = window["start_ns"], window["end_ns"]
            positions.append(len(rows))
            windows[len(rows)] = (start, end)
            rows.append(requests(path))
            completed.add(i)
        streams.append(positions)
    if (
        not empty
        or receipts != remote["receipts"]
        or len(set(receipts.values())) != len(receipts)
        or any(t.name not in known for t in root.glob("trial-*"))
    ):
        raise ValueError("missing empty claim or remote receipt mismatch")
    ledger = frozen.read_lines(root / "ledger.jsonl")
    charged = chronological(ledger, rows, streams, windows, meta["usd_cap"])
    if len(charged) > meta["request_cap"] or any(
        len({r[k] for r in charged}) != len(charged)
        for k in ("provider_request_id", "response_id")
    ):
        raise ValueError("unreconciled charge before restart")
    return deadline, completed, empty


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


def audit(root, meta, key, record, *, positions=None, prompts=None):
    """Prove the chronological ledger first. Never replace it with the serial view."""
    if positions is None:
        positions = range(len(meta["order"]))
    ranks = {position: i for i, position in enumerate(positions)}
    lanes = [[ranks[i] for i in lane if i in ranks] for lane in record["lanes"]]
    ledger = frozen.read_lines(root / "ledger.jsonl")
    by_position, windows, jobs = [], {}, []
    for i in positions:
        job, _, _ = frozen.identify(meta, key, i)
        path = root / job
        jobs.append(path)
        by_position.append(requests(path))
        if i < record["serial"]:
            windows[ranks[i]] = (
                int(path.stat().st_birthtime * 1e9),
                (path / "checked.json").stat().st_mtime_ns,
            )
        else:
            window = read(path / "window.json")
            if window["index"] != i or window["plan"] != key:
                raise ValueError("invalid trial window")
            windows[ranks[i]] = window["start_ns"], window["end_ns"]
    rows = chronological(ledger, by_position, lanes, windows, meta["usd_cap"])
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
        summary = frozen.reconcile_positions(
            view, meta, key, positions, prompts=prompts
        )
    if summary["requests"] != len(rows) or abs(summary["estimated_usd"] - spent) > 1e-8:
        raise ValueError("projection differs from actual charges")
    summary["ledger_sha256"] = frozen.sha256(root / "ledger.jsonl")
    summary["handoff_sha256"] = frozen.sha256(root / "handoff.json")
    summary["estimated_usd"] = spent
    return summary


def locked_prompts(meta, tasks, reserves):
    prompts = {}
    for slot, task in meta["inventory"]["qualified"].items():
        folder = tasks if task["name"] == slot else reserves
        prompt = frozen.Task((folder / task["name"]).resolve()).instruction
        if frozen.digest(prompt) != task["instruction_sha256"]:
            raise ValueError("changed terminal prompt")
        prompts[slot] = prompt
    return prompts


def settle_existing(root, key, tasks, reserves, incidents, *, save=False):
    """Reconcile completed workers without starting any new attempt."""
    import terminal_incidents

    if frozen.sha256(root / "plan.json") != key:
        raise ValueError("different original plan")
    meta = read(root / "plan.json")
    record = read(root / "handoff.json")
    start = read(root / "start.json")
    parallel = read(root / "parallel.json")
    expected = layout(meta, key, record["serial"])
    if (
        (root / "stop.json").exists()
        or start["sha256"] != key
        or not start["time"] <= record["time"] <= time.time()
        or any(record[k] != v for k, v in expected.items())
        or parallel["handoff"] != frozen.sha256(root / "handoff.json")
        or parallel["deadline"] != start["time"] + meta["wall_seconds"]
    ):
        raise ValueError("inconsistent campaign handoff")
    jobs = [frozen.identify(meta, key, i)[0] for i in range(len(meta["order"]))]
    if {p.name for p in root.glob("trial-*")} != set(jobs):
        raise ValueError("incomplete or unexpected job directories")
    positions = terminal_incidents.affected(root, meta, key, read(incidents))
    prompts = locked_prompts(meta, tasks, reserves)
    result = audit(root, meta, key, record, prompts=prompts)
    pending = {}
    for i, (job, row) in enumerate(zip(jobs, result["trials"], strict=True)):
        path = root / job / "checked.json"
        if path.exists() or i < record["serial"]:
            if read(path) != row:
                raise ValueError("changed trial receipt")
        else:
            pending[path] = row
    summary = root / "summary.json"
    if summary.exists() and (pending or read(summary) != result):
        raise ValueError("different settlement")
    if save and not summary.exists():
        for path, row in pending.items():
            frozen.write(path, row)
        frozen.write(summary, result)
    return {
        "attempts": len(jobs),
        "requests": result["requests"],
        "estimated_usd": result["estimated_usd"],
        "paired_replacements": len(positions),
        "original_ledger": result["ledger_sha256"],
        "incidents": frozen.sha256(incidents),
    }


def execute(args):
    root = args.output.resolve()
    key = args.sha256
    meta = frozen.read_plan(args.plan, key)
    record = read(root / "handoff.json")
    prompts = locked_prompts(meta, args.tasks, args.reserves)
    if args.resume:
        deadline, completed, claimed = checkpoint(
            root, meta, key, record, read(args.resume)
        )
        if not args.live:
            print(
                json.dumps(
                    {
                        "completed": sorted(completed),
                        "unstarted_claims": sorted(claimed),
                        "deadline": deadline,
                    }
                )
            )
            return
    elif not args.live:
        print(json.dumps(layout(meta, key, record["serial"])))
        return
    if args.live != frozen.sha256(root / "handoff.json"):
        raise ValueError("handoff changed")
    if not args.resume:
        deadline = check_handoff(root, meta, key, record)
        completed = set(range(record["serial"]))
        claimed = {record["serial"]}
    secret = frozen.provider_key()
    frozen.write(
        root / (f"resume-{len(completed)}.json" if args.resume else "parallel.json"),
        {
            "runner": frozen.sha256(Path(__file__)),
            "handoff": args.live,
            "deadline": deadline,
            "completed": sorted(completed),
            "claimed": sorted(claimed),
            "remote_inventory": frozen.sha256(args.resume) if args.resume else None,
        },
    )
    run_lanes(
        args,
        root,
        meta,
        key,
        record["lanes"],
        deadline,
        completed,
        claimed,
        secret,
        prompts,
        meta["usd_cap"],
        meta["request_cap"]
        - sum(
            len(requests(root / frozen.identify(meta, key, i)[0])) for i in completed
        ),
    )
    summary = audit(root, meta, key, record, prompts=prompts)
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


class RequestCapacity:
    """Reserve a full allowance for every active attempt, releasing unused calls."""

    def __init__(self, remaining):
        self.remaining = remaining
        self.lock = threading.Lock()

    def claim(self):
        with self.lock:
            if self.remaining < frozen.REQUESTS:
                raise ValueError("insufficient remaining campaign requests")
            self.remaining -= frozen.REQUESTS

    def settle(self, issued):
        if not 0 < issued <= frozen.REQUESTS:
            raise ValueError("invalid issued request count")
        with self.lock:
            self.remaining += frozen.REQUESTS - issued


def run_lanes(
    args,
    root,
    meta,
    key,
    lanes,
    deadline,
    completed,
    claimed,
    secret,
    prompts,
    usd_limit,
    remaining_requests,
):
    stopped = threading.Event()
    capacity = RequestCapacity(remaining_requests)

    def lane(positions):
        try:
            for i in positions:
                if i in completed:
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
                capacity.claim()
                path = root / job
                if i not in claimed:
                    path.mkdir(mode=0o700)
                elif any(path.iterdir()):
                    raise ValueError("trial no longer empty")
                start = time.time_ns()
                slot = meta["order"][i][0]
                with frozen.serving(
                    frozen.Meter(
                        0,
                        secret,
                        frozen.MODEL,
                        path / "meter.jsonl",
                        root / "ledger.jsonl",
                        usd_limit,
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
                spent = check_charges(path, usd_limit)
                capacity.settle(len(requests(path)))
                print("received", i, job, spent, flush=True)
        except BaseException:
            stopped.set()
            raise

    with ThreadPoolExecutor(max_workers=len(lanes)) as pool:
        list(pool.map(lane, lanes))


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("host", "remote", "sha256"):
        parser.add_argument(name)
    for name in ("plan", "tasks", "reserves", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--live", help="confirmed digest of exclusive handoff file")
    parser.add_argument(
        "--resume",
        type=Path,
        help="inventory from the idle worker after a pre-launch transport interruption",
    )
    execute(parser.parse_args())
