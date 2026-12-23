"""Recover a stopped public rotation after a documented full filesystem.

Run via runpy from its original, hash-verified checkout. Filter the old ledger
only after complete reconciliation. No models are invoked during registration.
"""

import argparse
import hashlib
import json
import os
import shutil
import sys
import time
from pathlib import Path

import exercises
from exercise_receipts import delivered, read
from exercises import limits, practice, save, sha
from native_evidence import ledger_check
from score import calls_in_order, read_lines, tally, turn_paths


def partition(order, lanes, issued, finished, size):
    if len(issued - finished) != 1 or not finished <= issued:
        raise ValueError("expected a single incomplete trial")
    (broken,) = issued - finished
    if sorted(i for lane in lanes for i in lane) != list(range(len(order))):
        raise ValueError("invalid lanes")
    for lane in lanes:
        prefix = lane[: len(issued.intersection(lane))]
        if set(prefix) != issued.intersection(lane) or (
            broken in lane and prefix[-1:] != [broken]
        ):
            raise ValueError("non-prefix schedule")
    group = list(range(broken // size * size, broken // size * size + size))
    roster = {"orch", "pi", "opencode"} | ({"baseline"} if size == 4 else set())
    if (
        not issued <= set(range(len(order)))
        or group[-1] >= len(order)
        or {order[i][2] for i in group} != roster
        or len({tuple(order[i][:2]) for i in group}) != 1
    ):
        raise ValueError("unbalanced group")
    kept = finished - set(group)
    remaining = sorted(set(range(len(order))) - kept)
    if any(
        [i for i in lane if i in kept] + [i for i in lane if i not in kept] != lane
        for lane in lanes
    ):
        raise ValueError("would reorder previously executed tasks")
    return broken, group, kept, remaining


def reconcile_prefix(paths, issued, kept, ledger, cap):
    rows = {}
    void = set()
    for i in sorted(issued):
        calls = turn_paths(paths[i])
        if not calls:
            raise ValueError("unobserved invocation")
        for f in calls:
            paid = [r for r in calls_in_order(f) if "reserved_usd" in r]
            if not paid or read_lines(f.with_suffix(".starts")) != [
                {"id": r["id"], "index": r["index"]} for r in paid
            ]:
                raise ValueError("inconsistent model requests")
            for r in paid:
                if r["id"] in rows:
                    raise ValueError("duplicate request")
                rows[r["id"]] = r
                if i not in kept:
                    void.add(r["id"])
    events = read_lines(ledger)
    keys = [r["id"] for r in events if r["phase"] == "reserve"]
    if set(keys) != set(rows):
        raise ValueError("unmatched ledger")
    spent = ledger_check(events, [rows[k] for k in keys], cap)
    prefix = b"".join(
        line
        for line in ledger.read_bytes().splitlines(keepends=True)
        if json.loads(line)["id"] not in void
    )
    return prefix, {
        "ledger": sha(ledger),
        "requests": len(rows),
        "usd": spent,
        "voided_requests": len(void),
        "voided_usd": sum(rows[k]["estimated_usd"] for k in sorted(void)),
        "retained_ledger": hashlib.sha256(prefix).hexdigest(),
    }


def design(opts):
    prior, settings, registration = opts.prior, opts.settings, opts.registration
    meta = read(prior / "plan.json")
    order = meta["order"]
    formal = meta.get("panel") != "preservation"
    ledger = settings / "ledger.jsonl"
    if formal:
        import parallel_exercises as runner
        from parallel_schedule import streams

        identity = runner.match_registration(meta, registration)
        spec = meta["campaign"]
        lanes = streams(order)
        record = read(prior / "parallel.json")
        runner.verify_stage_files(meta, prior)
        old = runner.prior_exposure(opts.earlier, registration, spec)
        if (
            meta["holdout"]
            or not all(name.startswith("D") for name, _, _ in order)
            or record["lanes"] != lanes
            or record["voided_exposure"] != old
            or record["runner"] != sha(Path(runner.__file__))
            or record["registration"] != identity
            or sha(ledger) != sha(prior / "ledger.jsonl")
            or any(
                sha(settings / ("settings-long.json" if n == "96" else "settings.json"))
                != h
                for n, h in spec["settings"].items()
            )
        ):
            raise ValueError("different frozen rotation")
        deadline = old["started"] + spec["seconds"]
        max_requests = spec["max_requests"]
    else:
        from redraft_study import manifest
        from study_receipts import design as registered_design

        spec = registered_design(prior)
        identity = sha(registration)
        proposal = manifest(
            settings / "baseline.json", settings / "settings.json", "preservation"
        )
        if read(registration) != json.loads(json.dumps(proposal)) or read(
            registration
        ) != {k: v for k, v in spec.items() if k not in ("started", "config")}:
            raise ValueError("changed development study")
        lanes = [list(range(len(order)))]
        old = {"usd": 0, "requests": 0}
        deadline = spec["started"] + spec["wall_seconds"]
        max_requests = spec["max_requests"]
    paths = [prior / "-".join(map(str, v)) for v in order]
    issued = {i for i, f in enumerate(paths) if f.exists()}
    finished = {
        i
        for i, f in enumerate(paths)
        if (f / "window.json").exists() and (f / "result.json").exists()
    }
    broken, group, kept, pending = partition(
        order, lanes, issued, finished, 3 if formal else 4
    )
    if formal and read(prior / "parallel-stop.json") != {
        "planned": len(order),
        "finished": sorted(finished),
    }:
        raise ValueError("unverified stop")
    failed = paths[broken]
    if formal and any((opts.earlier / paths[i].name).exists() for i in group):
        raise ValueError("already replayed group")
    missing = failed / "meter" / ("turn-1.cleanup" if formal else "turn-1.workspace")
    evidence = failed / "turn-1" / ("stderr.txt" if formal else "stdout.txt")
    if (
        missing.exists()
        or b"no space left on device" not in evidence.read_bytes().lower()
        or (prior / "recovery.json").exists()
    ):
        raise ValueError("unproven or repeated interruption")
    prefix, charges = reconcile_prefix(paths, issued, kept, ledger, spec["usd_cap"])
    if (
        charges["requests"] + old["requests"] >= max_requests
        or charges["usd"] + old["usd"] >= spec["usd_cap"]
    ):
        raise ValueError("no remaining exposure")
    return {
        "panel": "D" if formal else "preservation",
        "registration": identity,
        "runner": sha(Path(__file__)),
        "original_plan": sha(prior / "plan.json"),
        "reason": "No space left on device and missing meter evidence",
        "evidence": sha(evidence),
        "interrupted": broken,
        "repeat_group": group,
        "previously_issued": sorted(issued - set(kept)),
        "retained": len(kept),
        "pending": pending,
        "deadline": deadline,
        "cap": spec["usd_cap"],
        "max_requests": max_requests,
        "charges": charges,
        "earlier": old,
        "retained_results": hashlib.sha256(
            json.dumps([sha(paths[i] / "result.json") for i in sorted(kept)]).encode()
        ).hexdigest(),
    }, prefix


def execute(opts, record, prefix):
    root = opts.output
    settings = root.with_name(root.name + "-settings")
    prior = opts.prior
    meta = read(prior / "plan.json")
    formal = record["panel"] == "D"
    order = meta["order"]
    pending = record["pending"]
    start = time.time()
    if (
        sys.platform != "darwin"
        or start >= record["deadline"]
        or shutil.disk_usage(prior).free < 5 * 2**30
    ):
        raise ValueError("unavailable platform, time or disk")
    root.mkdir()
    settings.mkdir()
    save(root / "recovery.json", record)
    shutil.copyfile(prior / "plan.json", root / "plan.json")
    for file in prior.glob("config*.yaml"):
        shutil.copyfile(file, root / file.name)
    for f in opts.settings.glob("*.json"):
        shutil.copyfile(f, settings / f.name)
    ledger = settings / "ledger.jsonl"
    charges = record["charges"]
    extra = {
        "requests": record["earlier"]["requests"] + charges["voided_requests"],
        "usd": record["earlier"]["usd"] + charges["voided_usd"],
    }
    if formal:
        import parallel_exercises as driver

        spec = meta["campaign"]
        configs = {
            int(n): settings / ("settings-long.json" if n == "96" else "settings.json")
            for n in spec["settings"]
        }
        campaign = driver.Campaign(configs, spec["seconds"])
        campaign.deadline -= start - record["earlier"]["started"]
        campaign.verify_binaries()
        layout = read(prior / "parallel.json")
        save(root / "parallel.json", layout)
        guard = driver.Worker(campaign, extra, max(configs), spec["max_requests"])
        tasks = practice.TASKS
    else:
        from redraft_study import PANELS

        tasks = PANELS["preservation"]
        spec = meta
        guard = None
    with ledger.open("xb") as stream:
        stream.write(prefix)
    seen, versions = set(), set()
    for i, entry in enumerate(order):
        if i in pending:
            continue
        path = prior / "-".join(map(str, entry))
        (root / path.name).symlink_to(path.resolve(), target_is_directory=True)
        result = read(path / "result.json")
        usage = tally(path / "meter", len(result["turns"]), spec["model"], seen)
        versions.update(usage["versions"])
        if result["usage"] != usage or usage["issues"] or len(versions) != 1:
            raise ValueError("inconsistent retained observations")
    for i in pending:
        name, _rep, arm = order[i]
        task = tasks[name]
        seconds, maximum, _ = limits(task)
        if not formal:
            seconds, maximum = 600, 32
        needed = (seconds + 40) * len(task["turns"])
        while shutil.disk_usage(root).free < (6 if maximum == 96 else 5) * 2**30:
            if time.time() + needed >= record["deadline"]:
                raise ValueError("deadline reached")
            time.sleep(15)
        if time.time() + needed >= record["deadline"]:
            raise ValueError("deadline reached")
        if formal:
            driver.verify_stage_files(meta, root)
            driver.repository_revision(practice.REPO, layout["repository"])
            campaign.admit(seconds, len(task["turns"]), 3 - i % 3)
            client, config, options = (
                arm,
                root / f"config-{maximum}.yaml",
                configs[maximum],
            )
        else:
            from meter import reservation

            events = read_lines(ledger)
            exposure = {r["id"]: r["usd"] for r in events}
            if (
                len(exposure) + extra["requests"] + maximum > record["max_requests"]
                or sum(exposure.values())
                + extra["usd"]
                + maximum * reservation(spec["model"], 4096)
                > spec["usd_cap"]
            ):
                raise ValueError("insufficient remaining study budget")
            client = "orch" if arm == "baseline" else arm
            config = root / "config.yaml"
            options = settings / (
                "baseline.json" if arm == "baseline" else "settings.json"
            )
        folder = root / "-".join(map(str, order[i]))
        window = {
            "position": i,
            "order": order[i],
            "start_ns": time.monotonic_ns(),
            "wall": time.time(),
            "load": os.getloadavg(),
            "disk_free": shutil.disk_usage(root).free,
        }
        result = exercises.attempt(
            task, None, folder, options, client, config, campaign=guard
        )
        window.update(end_ns=time.monotonic_ns(), load_end=os.getloadavg())
        save(folder / "window.json", window)
        usage = tally(folder / "meter", len(result["turns"]), spec["model"], seen)
        versions.update(usage["versions"])
        if not formal:
            result.update(arm=arm, delivered=delivered(folder, task, result))
        result.update(usage=usage)
        save(folder / "result.json", result)
        print(i, result["status"], usage["issues"], flush=True)
        if (
            usage["issues"]
            or len(versions) != 1
            or (not formal and result["status"] == "constraint_failed")
        ):
            raise ValueError("inspect new evidence")
    if formal:
        from exercise_receipts import collect

        shutil.copyfile(ledger, root / "ledger.jsonl")
        report = collect(root, None, opts.registration)
        if not report["metering_complete"]:
            raise ValueError("unreconciled meter")
    else:
        from study_receipts import collect

        report = collect(root, ledger)
        if report["missing"]:
            raise ValueError("missing development attempts")
    save(root / "reconciled.json", report)


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("prior", "settings", "registration", "output", "receipt"):
        parser.add_argument(key, type=Path)
    parser.add_argument("--earlier", type=Path)
    parser.add_argument("--live")
    options = parser.parse_args()
    record, prefix = design(options)
    if not options.live:
        if options.receipt.exists():
            raise ValueError("registration exists")
        save(options.receipt, record)
        print(
            "prepared",
            record["panel"],
            record["retained"],
            len(record["pending"]),
            sha(options.receipt),
        )
    elif options.live != sha(options.receipt) or record != read(options.receipt):
        raise ValueError("different amendment")
    else:
        execute(options, record, prefix)
