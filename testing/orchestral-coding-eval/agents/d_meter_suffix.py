"""Resume the unissued public D suffix once, retaining the failed run and its two outstanding reservations."""

import argparse
import hashlib
import json
import os
import shutil
import sys
import time
from pathlib import Path

import parallel_exercises as driver
from exercise_receipts import read
from exercises import attempt, limits, practice, save, sha
from native_evidence import ledger_check
from score import calls_in_order, read_lines, tally, turn_paths

RECOVERY = "26d6f4df28436957df3b945d57493633345287d2abb96273a3f0115e1b3c063a"
LEDGER = "125b96bc68523eb10a643cacbfeb0b3584df0f568b6724018613001f9d2956cb"
INCIDENT = "afdeffb85b64af4c9cff5086c22ff871b3c5657979d8e23c8ba335e039bef94a"
STOP = 265


def exposure(calls, events, gaps, cap):
    ids = [e["id"] for e in events if e["phase"] == "reserve"]
    index = {r["id"]: r for r in calls}
    if (
        len(ids) != len(index)
        or len(index) != len(calls)
        or set(ids) != set(index)
        or {
            k
            for k, r in index.items()
            if not r.get("provider_request_id") or not r.get("response_id")
        }
        != gaps
    ):
        raise ValueError("unreconciled requests")
    held = 0
    for key in gaps:
        r = index[key]
        if (
            r.get("delivered") is not False
            or r.get("rejected") not in ("TimeoutError", "ConnectionResetError")
            or any(
                field in r
                for field in (
                    "estimated_usd",
                    "usage",
                    "http_status",
                    "provider_request_id",
                    "response_id",
                )
            )
            or not 0 < r["reserved_usd"] < cap
            or [v for v in events if v["id"] == key]
            != [{"id": key, "phase": "reserve", "usd": r["reserved_usd"]}]
        ):
            raise ValueError("not a documented unacknowledged request")
        held += r["reserved_usd"]
    settled = ledger_check(
        [e for e in events if e["id"] not in gaps],
        [index[k] for k in ids if k not in gaps],
        cap - held,
    )
    return {
        "requests": len(ids),
        "reserved_unsettled_usd": held,
        "settled_usd": settled,
        "total_usd": None,
    }


def check(root, registration):
    settings = root.with_name(root.name + "-settings")
    ledger = settings / "ledger.jsonl"
    if sha(root / "recovery.json") != RECOVERY or sha(ledger) != LEDGER:
        raise ValueError("changed checkpoint")
    disk = read(root / "recovery.json")
    meta = read(root / "plan.json")
    key = driver.match_registration(meta, registration)
    spec = meta["campaign"]
    if (
        key != disk["registration"]
        or sha(root / "plan.json") != disk["original_plan"]
        or meta["holdout"]
        or disk["panel"] != "D"
        or spec["usd_cap"] != disk["cap"]
        or spec["max_requests"] != disk["max_requests"]
    ):
        raise ValueError("incorrect registration")
    driver.verify_stage_files(meta, root)
    layout = read(root / "parallel.json")
    driver.repository_revision(practice.REPO, layout["repository"])
    if layout["runner"] != sha(Path(driver.__file__)):
        raise ValueError("changed runner")
    cutoff = disk["pending"].index(STOP)
    todo = disk["pending"][cutoff + 1 :]
    if len(todo) != 25 or any(i <= STOP for i in todo):
        raise ValueError("unexpected schedule")
    calls, results = [], []
    gaps = set()
    for i, entry in enumerate(meta["order"]):
        folder = root / "-".join(map(str, entry))
        if i in todo:
            if folder.exists() or folder.is_symlink():
                raise ValueError("already issued")
            continue
        result = read(folder / "result.json")
        results.append(sha(folder / "result.json"))
        if (result["task"], result["client"]) != (entry[0], entry[2]):
            raise ValueError("different client or task")
        paths = turn_paths(folder)
        if len(paths) != len(result["turns"]) or not paths:
            raise ValueError("unobserved turn")
        for path in paths:
            paid = [r for r in calls_in_order(path) if "reserved_usd" in r]
            if not paid or read_lines(path.with_suffix(".starts")) != [
                {"id": r["id"], "index": r["index"]} for r in paid
            ]:
                raise ValueError("unmatched reservation")
            if i == STOP:
                cleanup = read(path.with_suffix(".cleanup"))
                if (
                    sha(path) != INCIDENT
                    or len(paths) != 1
                    or result["status"] != "agent_error"
                    or result["turns"][0]["exit_code"] != 1
                    or cleanup["metering_complete"] is not False
                    or cleanup["campaign_exhausted"] is not False
                ):
                    raise ValueError("unexpected stopping reason")
                gaps = {r["id"] for r in paid if not r.get("provider_request_id")}
                if len(gaps) != 2:
                    raise ValueError("different number of charges")
            calls.extend(paid)
    extra = disk["earlier"]["usd"] + disk["charges"]["voided_usd"]
    count = disk["earlier"]["requests"] + disk["charges"]["voided_requests"]
    account = exposure(calls, read_lines(ledger), gaps, spec["usd_cap"] - extra)
    allowance = {
        "usd": extra + account["settled_usd"] + account["reserved_unsettled_usd"],
        "requests": count + account["requests"],
    }
    record = {
        "prior": RECOVERY,
        "registration": key,
        "ledger": LEDGER,
        "incident": INCIDENT,
        "results": hashlib.sha256(json.dumps(results).encode()).hexdigest(),
        "driver": sha(Path(__file__)),
        "deadline": disk["deadline"],
        "cap": spec["usd_cap"],
        "max_requests": spec["max_requests"],
        "exposure_including_voided": allowance,
        "ledger_summary": account,
        "retained": len(results),
        "pending": todo,
        "scope": "Public D. Never repeat the issued agent failure. Two unsettled calls keep total cost unknown and the original wall deadline applies.",
    }
    return record, meta, settings


def execute(root, registration, report):
    record, meta, settings = check(root, registration)
    if (
        record != read(report)
        or sys.platform != "darwin"
        or time.time() >= record["deadline"]
    ):
        raise ValueError("different registration, platform or deadline")
    output = root.with_name(root.name + "-suffix")
    output.mkdir()
    save(output / "continuation.json", record)
    configs = {}
    folder = output / "settings"
    folder.mkdir()
    spec = meta["campaign"]
    for n, digest in spec["settings"].items():
        path = folder / ("settings-long.json" if int(n) == 96 else "settings.json")
        shutil.copyfile(settings / path.name, path)
        if sha(path) != digest:
            raise ValueError("changed settings")
        configs[int(n)] = path
    campaign = driver.Campaign(configs, spec["seconds"])
    campaign.deadline = time.monotonic() + record["deadline"] - time.time()
    campaign.verify_binaries()
    campaign.ledger.touch(exist_ok=False)
    guard = driver.Worker(
        campaign,
        record["exposure_including_voided"],
        max(configs),
        spec["max_requests"],
    )
    seen, versions = set(), set()
    for i in record["pending"]:
        entry = meta["order"][i]
        name, _, arm = entry
        task = practice.TASKS[name]
        seconds, maximum, _ = limits(task)
        while shutil.disk_usage(output).free < (6 if maximum == 96 else 5) * 2**30:
            campaign.admit(seconds, len(task["turns"]), 3 - i % 3)
            time.sleep(15)
        driver.verify_stage_files(meta, root)
        driver.repository_revision(
            practice.REPO, read(root / "parallel.json")["repository"]
        )
        campaign.admit(seconds, len(task["turns"]), 3 - i % 3)
        trial = output / "-".join(map(str, entry))
        window = {
            "position": i,
            "order": entry,
            "start_ns": time.monotonic_ns(),
            "wall": time.time(),
            "load": os.getloadavg(),
            "disk_free": shutil.disk_usage(output).free,
        }
        result = attempt(
            task,
            None,
            trial,
            configs[maximum],
            arm,
            root / f"config-{maximum}.yaml",
            campaign=guard,
        )
        window.update(end_ns=time.monotonic_ns(), load_end=os.getloadavg())
        save(trial / "window.json", window)
        usage = tally(trial / "meter", len(result["turns"]), spec["model"], seen)
        versions.update(usage["versions"])
        result.update(usage=usage)
        save(trial / "result.json", result)
        print(i, result["status"], usage["issues"], flush=True)
        if usage["issues"] or len(versions) != 1:
            raise ValueError("inspect new evidence")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "report"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--live")
    args = parser.parse_args()
    os.umask(0o077)
    if args.live:
        if args.live != sha(args.report):
            raise ValueError("different plan")
        execute(args.root.resolve(), args.registration, args.report)
    else:
        record, _, _ = check(args.root.resolve(), args.registration)
        if args.report.exists():
            raise ValueError("choose a fresh report")
        save(args.report, record)
        print(sha(args.report))
