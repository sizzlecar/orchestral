"""Authorize one paired replacement for each proven verifier transport failure."""

import argparse
import os
import time
from collections import defaultdict
from pathlib import Path

import terminal_controls
import terminal_incidents
import terminal_parallel as parallel
import terminal_trials as frozen
from terminal_parallel import read
from terminal_trials import sha256, write


def verify_references(meta, key, previous, report):
    tasks = list(meta["inventory"]["qualified"].values())
    rows = report["references"]
    if (
        report["original"] != previous
        or report["plan"] != key
        or report["runner"] != sha256(Path(terminal_controls.__file__))
        or report.get("oracle_env") != terminal_controls.ORACLE_ENV
        or report["files"] != meta["verifier_transport"]
        or len(tasks) != 8
        or len(rows) != 3 * len(tasks)
        or len({r["receipt"] for r in rows}) != len(rows)
    ):
        raise ValueError("insufficient reference controls")
    for i, row in enumerate(rows):
        task = tasks[i % len(tasks)]
        if (row["identities"], row["tests"]) != (
            task["test_digest"],
            task["test_count"],
        ) or any(not row[k] for k in ("receipt", "lock", "ctrf", "stdout")):
            raise ValueError("control drift")


def budget(meta, original, start, key, now):
    if (
        start["sha256"] != key
        or original["plan"] != key
        or len(original["trials"]) != len(meta["order"])
        or not start["time"] <= now < start["time"] + meta["wall_seconds"]
        or not 0 < original["requests"] <= meta["request_cap"] - frozen.REQUESTS
        or not 0 < original["estimated_usd"] < meta["usd_cap"]
    ):
        raise ValueError("original campaign incomplete or budget exhausted")
    return {
        "deadline": start["time"] + meta["wall_seconds"],
        "usd_remaining": meta["usd_cap"] - original["estimated_usd"],
        "requests_remaining": meta["request_cap"] - original["requests"],
    }


def selection(meta, positions):
    if (
        not positions
        or positions != sorted(set(positions))
        or any(not 0 <= i < len(meta["order"]) for i in positions)
    ):
        raise ValueError("invalid replacement selection")
    groups = defaultdict(list)
    lanes = defaultdict(list)
    for i in positions:
        slot, rep, arm = meta["order"][i]
        groups[slot, rep].append(arm)
        lanes[slot].append(i)
    if any(sorted(arms) != ["opencode", "orch", "pi"] for arms in groups.values()):
        raise ValueError("incomplete paired replacement")
    return list(lanes.values())


def preflight(args):
    root = args.original.resolve()
    original = root / "plan.json"
    prior = read(original)
    start = read(root / "start.json")
    previous = args.key
    key = sha256(args.plan)
    meta = frozen.read_plan(args.plan, key)
    if (
        terminal_controls.amended(original, previous, Path(args.remote) / "cache")
        != meta
    ):
        raise ValueError("unapproved verifier amendment")
    verify_references(meta, key, previous, read(args.controls))
    handoff = read(root / "handoff.json")
    if (
        (root / "stop.json").exists()
        or any(
            handoff[k] != v
            for k, v in parallel.layout(prior, previous, handoff["serial"]).items()
        )
        or not start["time"] <= handoff["time"] <= time.time()
    ):
        raise ValueError("inconsistent first campaign")
    summary = parallel.audit(root, prior, previous, handoff)
    if summary != read(root / "summary.json"):
        raise ValueError("original ledger mismatch")
    positions = terminal_incidents.affected(root, prior, previous, read(args.incidents))
    record = {
        "plan": key,
        "original": previous,
        "original_summary": sha256(root / "summary.json"),
        "incidents": sha256(args.incidents),
        "controls": sha256(args.controls),
        "sources": {
            Path(m.__file__).name: sha256(Path(m.__file__))
            for m in (terminal_incidents, terminal_controls, parallel)
        },
        "runner": sha256(Path(__file__)),
        "serial": 0,
        "positions": positions,
        "lanes": selection(meta, positions),
        **budget(meta, summary, start, previous, time.time()),
    }
    prompts = {}
    for slot, task in meta["inventory"]["qualified"].items():
        folder = args.tasks if task["name"] == slot else args.reserves
        prompt = frozen.Task((folder / task["name"]).resolve()).instruction
        if frozen.digest(prompt) != task["instruction_sha256"]:
            raise ValueError("different task")
        prompts[slot] = prompt
    return record, meta, prompts


def validate_usage(initial, extra, record):
    if (
        extra["requests"] > record["requests_remaining"]
        or extra["estimated_usd"] > record["usd_remaining"]
        or len(extra["trials"]) != len(record["positions"])
        or any(
            initial["trials"][i]["order"] != r["order"]
            for i, r in zip(record["positions"], extra["trials"], strict=True)
        )
        or {t["receipt"] for t in initial["trials"]}
        & {t["receipt"] for t in extra["trials"]}
    ):
        raise ValueError("invalid replacement exposure or order")


def run(args):
    record, meta, prompts = preflight(args)
    key = record["plan"]
    root = args.output.resolve()
    if not args.live:
        root.mkdir(mode=0o700)
        write(root / "plan.json", meta)
        write(root / "handoff.json", record)
        print("registered", len(record["positions"]), sha256(root / "handoff.json"))
        return
    if (
        args.live != sha256(root / "handoff.json")
        or read(root / "handoff.json") != record
        or sha256(root / "plan.json") != key
        or {p.name for p in root.iterdir()} != {"plan.json", "handoff.json"}
    ):
        raise ValueError("used or changed registration")
    # One exclusive claim. Never erase this marker after an interruption.
    secret = frozen.provider_key()
    write(root / "start.json", {"handoff": args.live, "time": time.time()})
    parallel.run_lanes(
        args,
        root,
        meta,
        key,
        record["lanes"],
        record["deadline"],
        set(),
        set(),
        secret,
        prompts,
        record["usd_remaining"],
        record["requests_remaining"],
    )
    summary = parallel.audit(root, meta, key, record, positions=record["positions"])
    initial = read(args.original / "summary.json")
    validate_usage(initial, summary, record)
    for field in ("response_id", "provider_request_id", "id"):
        ids = set()
        for folder in (args.original, root):
            for job in folder.glob("trial-*"):
                for row in parallel.requests(job):
                    if row[field] in ids:
                        raise ValueError("duplicate identity across campaigns")
                    ids.add(row[field])
        if len(ids) != initial["requests"] + summary["requests"]:
            raise ValueError("unmatched request set")
    write(root / "summary.json", summary)
    print(
        "reconciled",
        len(summary["trials"]),
        summary["requests"],
        summary["estimated_usd"],
    )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("host", "remote", "key"):
        parser.add_argument(key)
    for key in (
        "original",
        "incidents",
        "plan",
        "controls",
        "tasks",
        "reserves",
        "output",
    ):
        parser.add_argument(key, type=Path)
    parser.add_argument("--live", help="digest of the registered replacement handoff")
    run(parser.parse_args())
