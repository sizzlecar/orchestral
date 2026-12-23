"""Repeat one A rotation after a verified independent compiler disk failure.

Use the frozen campaign driver, native adapters, runner and grading code.
The original campaign must close before any replacement request is admitted.
"""

import argparse
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import a_receipts
from a_campaign import HERE, design, save, sha
from a_receipts import read
from meter import reservation
from score import calls_in_order

DISK_FAILURE = "rustc-LLVM ERROR: IO failure on output stream: No space left on device"


def group(plan, index):
    start = index - index % 3
    order = plan["order"][start : start + 3]
    if (
        index < 0
        or len(order) != 3
        or len({tuple(r[:2]) for r in order}) != 1
        or {r[2] for r in order} != {"orch", "pi", "opencode"}
    ):
        raise ValueError("expected all three original clients")
    return order


def attempt_dir(root, plan, entry):
    name, rep, arm = entry
    return (
        root
        / "jobs"
        / f"client-{list(plan['clients']).index(arm)}"
        / name
        / f"attempt-{rep}"
    )


def proof(folder):
    error = folder / "verification/0/stderr.txt"
    record = read(folder / "result.json")
    grade = record["verification"]
    if (
        record["status"] != "verification_failed"
        or grade["passed"]
        or grade["commands"][0]["process"]["exit_code"] != 101
        or DISK_FAILURE not in error.read_text(errors="replace").splitlines()
    ):
        raise ValueError("unconfirmed independent compiler failure")
    return sha(error)


def registration(opts):
    plan = read(opts.original)
    if (
        plan["scope"] != "stage A"
        or plan != read(opts.root / "plan.json")
        or design(opts.runner, opts.settings, None) != plan
    ):
        raise ValueError("different A registration, runner, settings or client")
    order = group(plan, opts.index)
    folders = [attempt_dir(opts.root, plan, r) for r in order]
    for r, f in zip(order, folders, strict=True):
        data = read(f / "result.json")
        if (data["task"], data["repetition"]) != tuple(r[:2]) or read(
            f / "meter/manifest.json"
        )["binary"] != plan["clients"][r[2]]:
            raise ValueError("unmatched original trial")
    task = order[0][0]
    (spec,) = [r for r in read(HERE.parent / "tasks.json")["tasks"] if r["id"] == task]
    turns = 3 * (1 + int(spec.get("inspect_first", False)))
    # A single selected task and repetition 1 starts with client index 0.
    # Register its config order explicitly to recover the original rotation.
    isolated = {
        **plan,
        "scope": "A replacement",
        "tasks": [task],
        "clients": {r[2]: plan["clients"][r[2]] for r in order},
        "order": [[task, 1, arm] for _, _, arm in order],
        "turns": turns,
        "max_requests": turns * plan["limits"][1],
    }
    return {
        "original": sha(opts.original),
        "started": (opts.root / "plan.json").stat().st_birthtime,
        "index": opts.index,
        "order": order,
        "reason": "Independent verifier reported a compiler output failure on a full filesystem.",
        "evidence": proof(folders[opts.index % 3]),
        "original_results": [sha(f / "result.json") for f in folders],
        "collector": sha(Path(a_receipts.__file__)),
        "driver": sha(Path(__file__)),
        "isolated": isolated,
    }


def remaining(plan, record, original, start, now):
    turns = record["isolated"]["turns"]
    calls = record["isolated"]["max_requests"]
    exposure = calls * reservation(plan["model"], plan["limits"][2])
    remaining = int(start + plan["wall_seconds"] - now)
    if (
        start != record["started"]
        or start > now
        or remaining < turns * (plan["limits"][0] + 31)
        or original["recorded"] != len(plan["order"])
        or original["requests"] + calls > plan["max_requests"]
        or original["estimated_usd"] + exposure > plan["usd_cap"]
    ):
        raise ValueError("incomplete rotation or insufficient original budget")
    return remaining


def identities(root, plan):
    unique = set()

    def claim(key, value):
        if not value or (key, value) in unique:
            raise ValueError("missing or reused identity")
        unique.add((key, value))

    for row in plan["order"]:
        meter = attempt_dir(root, plan, row) / "meter"
        claim("session", read(meter / "manifest.json")["session"])
        claim("native", read(meter / "turn-1.session")["session"])
        for path in meter.glob("turn-*.jsonl"):
            for call in calls_in_order(path):
                if "reserved_usd" in call:
                    for key in ("id", "provider_request_id", "response_id"):
                        claim(key, call.get(key))
    return unique


def assess(opts, record, original):
    out = opts.output
    plan = read(opts.original)
    replay = read(out / "plan.json")
    launch = read(out / "launch.json")
    if (
        replay != {**record["isolated"], "wall_seconds": launch["remaining_seconds"]}
        or launch["amendment"] != sha(opts.receipt)
        or launch["prior_ledger"] != sha(opts.settings.parent / "ledger.jsonl")
        or sha(out / "jobs/agent-config.yaml")
        != sha(opts.root / "jobs/agent-config.yaml")
        or identities(opts.root, plan) & identities(out, replay)
    ):
        raise ValueError("unverified replacement")
    extra = a_receipts.collect_triplet(
        out, out / "plan.json", out / "settings/ledger.jsonl"
    )
    for r, t in zip(record["order"], replay["order"], strict=True):
        old, new = attempt_dir(opts.root, plan, r), attempt_dir(out, replay, t)
        if sha(old / "turn-1/prompt.txt") != sha(new / "turn-1/prompt.txt"):
            raise ValueError("prompt changed")
        if any(
            DISK_FAILURE.encode() in f.read_bytes()
            for f in (new / "verification").glob("*/stderr.txt")
        ):
            raise ValueError("recurring infrastructure failure, no more replacements")
    admitted = list(original["observations"])
    start = record["index"] // 3 * 3
    for j, (entry, updated) in enumerate(
        zip(record["order"], extra["observations"], strict=True)
    ):
        old = admitted[start + j]
        if [old["task"], old["repetition"], old["arm"]] != entry or [
            updated["task"],
            updated["repetition"],
            updated["arm"],
        ] != [entry[0], 1, entry[2]]:
            raise ValueError("mislabeled rotation")
        admitted[start + j] = {**updated, "repetition": entry[1], "replacement": True}
    return {
        "amendment": sha(opts.receipt),
        "charged_requests": original["requests"] + extra["requests"],
        "charged_usd": round(original["estimated_usd"] + extra["estimated_usd"], 10),
        "replacement": extra,
        "observations": admitted,
    }


def run(opts):
    record = registration(opts)
    if not opts.live:
        if opts.receipt.exists():
            raise ValueError("already registered")
        save(opts.receipt, record)
        print("registered", sha(opts.receipt))
        return
    if (
        opts.live != sha(opts.receipt)
        or record != read(opts.receipt)
        or sys.platform != "darwin"
        or not (opts.root / "exit.json").exists()
        or opts.output.exists()
        or any((d / ".git").exists() for d in opts.output.parents)
        or shutil.disk_usage(opts.output.parent).free < 6 * 2**30
    ):
        raise ValueError(
            "unconfirmed registration, incomplete campaign or unsuitable output"
        )
    ledger = opts.settings.parent / "ledger.jsonl"
    original = a_receipts.collect(opts.root, opts.original, ledger)
    plan = read(opts.original)
    start = (opts.root / "plan.json").stat().st_birthtime
    if start > (opts.root / "jobs").stat().st_birthtime:
        raise ValueError("cannot prove original deadline")
    out = opts.output
    seconds = remaining(plan, record, original, start, time.time()) - 5
    if seconds < record["isolated"]["turns"] * (plan["limits"][0] + 31):
        raise ValueError("insufficient remaining launch time")
    (opts.settings.parent / "a-replacement.claim").touch(exist_ok=False)
    out.mkdir()
    (out / "settings").mkdir()
    config = out / "settings/settings.json"
    shutil.copyfile(opts.settings, config)
    isolated = {**record["isolated"], "wall_seconds": seconds}
    save(out / "plan.json", isolated)
    save(
        out / "launch.json",
        {
            "amendment": opts.live,
            "prior_ledger": sha(ledger),
            "remaining_seconds": seconds,
            "deadline": start + plan["wall_seconds"],
        },
    )
    argv = [
        opts.runner,
        "run",
        "--repo",
        opts.repo,
        "--output",
        out / "jobs",
        "--timeout-secs",
        str(plan["limits"][0]),
        "--warm-dependencies",
        "--repetitions",
        "1",
        "--metered-stage-seconds",
        str(seconds),
        "--task",
        isolated["tasks"][0],
    ]
    for arm in isolated["clients"]:
        path = out / (arm + ".json")
        save(
            path,
            {
                "name": arm,
                "model": plan["model"],
                "requests_per_turn": plan["limits"][1],
                "argv": [
                    sys.executable,
                    "-B",
                    str(HERE / "native.py"),
                    "launch",
                    str(config),
                    arm,
                    "{config}",
                    "{session_id}",
                    "{prompt}",
                ],
            },
        )
        argv.extend(["--agent-config", path])
    if time.time() + seconds > start + plan["wall_seconds"]:
        raise ValueError("stale launch timestamp")
    result = subprocess.run(argv, check=False)
    save(out / "exit.json", {"runner_exit": result.returncode})
    report = assess(opts, record, original)
    save(out / "reconciled.json", report)
    print(
        "reconciled",
        len(report["observations"]),
        report["charged_requests"],
        report["charged_usd"],
    )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for field in (
        "root",
        "original",
        "runner",
        "settings",
        "repo",
        "output",
        "receipt",
    ):
        parser.add_argument(field, type=Path)
    parser.add_argument("index", type=int)
    parser.add_argument("--live")
    run(parser.parse_args())
