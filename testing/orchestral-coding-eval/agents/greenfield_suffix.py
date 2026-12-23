"""Continue only the unissued suffix of the registered greenfield study.

Run from the original frozen checkout with this script on stdin. Preserve
the failed delivery and the unknown provider charge. No replacement attempts.
"""

import argparse
import json
import os
import shutil
import sys
import time
from pathlib import Path

from exercise_receipts import delivered, read
from exercises import attempt, save, sha
from native_evidence import ledger_check
from redraft_study import manifest
from score import read_lines, tally
from study_receipts import design

REGISTRATION = "0c5b5d529cf097c9a2cc1073ec519ee38657e85f0e882980128e49e35d156b50"
INSTANCE = "a2eee0dba4d6e2ea5622e9a819bce5e4cf12b1c6c94a508909576a528ba66451"
LEDGER = "f60a9232624852dcfdd021ab6525366c3556cdae4f081c31505934be03ee0d4a"
STOP = 77
DISK_STOP = 90
DISK_LEDGER = "e3a96f72495027d69078b7a395c44a89c14c10c9cefa3802a895ecebfde5e3b7"


def balance(issued, ledger, cap, unknown):
    if [r["id"] for r in issued if not r.get("provider_request_id")] != [unknown]:
        raise ValueError("unexpected unmatched issues")
    gap = next(r for r in issued if r["id"] == unknown)
    reserve = gap["reserved_usd"]
    if (
        gap.get("rejected") != "TimeoutError"
        or gap.get("ms", 0) < 90_000
        or gap.get("delivered") is not False
        or any(
            k in gap for k in ("http_status", "usage", "response_id", "estimated_usd")
        )
        or not 0 < reserve < cap
        or [r for r in ledger if r["id"] == unknown]
        != [{"id": unknown, "phase": "reserve", "usd": reserve}]
        or [r["id"] for r in ledger if r["phase"] == "reserve"]
        != [r["id"] for r in issued]
    ):
        raise ValueError("unverified timeout reservation")
    # Charge the full outstanding ceiling against the cap throughout.
    known = ledger_check(
        [r for r in ledger if r["id"] != unknown],
        [r for r in issued if r["id"] != unknown],
        cap - reserve,
    )
    return {
        "issued": len(issued),
        "settled_usd": round(known, 10),
        "unknown_reserved_usd": reserve,
        "total_usd": None,
    }


def check(root, settings, registration, size):
    ledger = settings / "ledger.jsonl"
    if (
        sha(registration) != REGISTRATION
        or sha(root / "plan.json") != INSTANCE
        or (size == STOP and sha(ledger) != LEDGER)
        or (
            size == DISK_STOP
            and (
                sha(ledger) != DISK_LEDGER or not (settings / "suffix.claim").is_file()
            )
        )
    ):
        raise ValueError("different campaign")
    plan = design(root)
    m = manifest(settings / "baseline.json", settings / "settings.json", "greenfield")
    if read(registration) != json.loads(json.dumps(m)) or read(registration) != {
        k: v for k, v in plan.items() if k not in ("started", "config")
    }:
        raise ValueError("driver or settings drift")
    order = plan["order"]
    if (
        len(order) != 100
        or size not in (STOP, DISK_STOP, len(order))
        or {
            p.name
            for p in root.iterdir()
            if not (p.is_file() and p.name.endswith(".agent.override.yaml"))
        }
        != {"plan.json", "config.yaml", *("-".join(map(str, r)) for r in order[:size])}
    ):
        raise ValueError("unplanned attempt or artifact")
    seen, versions = set(), set()
    issued = []
    previous = 0
    for i, entry in enumerate(order[:size], 1):
        path = root / "-".join(map(str, entry))
        result, window = read(path / "result.json"), read(path / "window.json")
        receipt = read(path / "meter/manifest.json")
        usage = tally(path / "meter", 1, plan["model"], seen)
        versions.update(usage["versions"])
        if (
            window["order"] != entry
            or not previous < window["start_ns"] < window["end_ns"]
            or result["arm"] != entry[2]
            or receipt["binary"] != plan["clients"][entry[2]]
            or result["usage"] != usage
            or len(result["turns"]) != 1
            or result["status"] == "constraint_failed"
            or len(versions) != 1
            or result["delivered"] != delivered(path, plan["cases"][entry[0]], result)
            or usage["issues"] != (["missing request identity"] if i == STOP else [])
        ):
            raise ValueError(f"trial mismatch at {i}")
        previous = window["end_ns"]
        rows = read_lines(path / "meter/turn-1.jsonl")
        if i == STOP:
            if result["delivered"] or result["status"] != "agent_error":
                raise ValueError("delivery must remain failed")
            (unknown,) = [r["id"] for r in rows if r["index"] == 7]
        issued.extend(
            sorted((r for r in rows if "reserved_usd" in r), key=lambda r: r["index"])
        )
    if len(issued) > plan["max_requests"]:
        raise ValueError("request limit exceeded")
    exposure = balance(issued, read_lines(ledger), plan["usd_cap"], unknown)
    print(exposure, flush=True)
    return plan, seen, versions, exposure


def metrics(rows, tasks, plan):
    """Recompute both denominators for every whole-task bootstrap sample."""
    from random import Random

    from score import quantile
    from study_receipts import interval

    def ratios(sample, peer):
        pairs = [
            (rows[(task, rep, "orch")], rows[(task, rep, peer)])
            for task in sample
            for rep in range(1, 6)
        ]
        shared = [(a, b) for a, b in pairs if a["passed"] and b["passed"]]

        def cost(values):
            n = sum(v["passed"] for v in values)
            if not n or any(v["usd"] is None for v in values):
                return None
            return sum(v["usd"] for v in values) / n

        a, b = (cost(v) for v in zip(*pairs))
        return (
            a / b if a is not None and b else None,
            quantile([a["ms"] for a, _ in shared], 0.5)
            / quantile([b["ms"] for _, b in shared], 0.5)
            if shared
            else None,
            len(shared),
        )

    output = {}
    for arm in ("orch", "baseline", "pi", "opencode"):
        batch = [r for (_, _, a), r in rows.items() if a == arm]
        n = sum(r["passed"] for r in batch)
        complete = all(r["usd"] is not None for r in batch)
        spent = sum(r["usd"] for r in batch) if complete else None
        output[arm] = {
            "observed": len(batch),
            "behavior": sum(r["behavior"] for r in batch),
            "delivered_and_checked": n,
            "usd": spent,
            "usd_per_checked": spent / n if n and complete else None,
            "missing_parent_rejections": sum(r["rejected"] for r in batch)
            if arm in ("orch", "baseline")
            else None,
        }
        if arm == "orch":
            continue
        rng = Random(plan["seed"])
        cost, median, common = ratios(tasks, arm)
        samples = [
            ratios(rng.choices(tasks, k=len(tasks)), arm) for _ in range(plan["draws"])
        ]
        output[arm]["orch_vs_arm"] = {
            "cost_ratio": cost,
            "cost_ratio_95": interval([r[0] for r in samples]) if complete else None,
            "common": common,
            "p50_ratio": median,
            "p50_ratio_95": interval([r[1] for r in samples]),
            "sufficient_latency": False,
        }
    return output


def outcomes(root, destination, plan, exposure):
    from greenfield_review import load, probe

    destination.mkdir()
    rows = {}
    for task, rep, arm in plan["order"]:
        folder = root / f"{task}-{rep}-{arm}"
        result = read(folder / "result.json")
        r = probe(folder, plan["cases"][task], destination / folder.name)
        if (
            r["probe"]
            != plan["checks"]["original" if task in plan["original"] else "transfer"]
        ):
            raise ValueError("unregistered probe")
        rejected = None
        if arm in ("orch", "baseline"):
            rejected = sum(
                a.tool == "apply_patch"
                and a.error is True
                and a.result.get("code") == "patch_parent_missing"
                for a in load(folder, "orch", 1)
            )
        rows[(task, rep, arm)] = {
            "behavior": r["behavior"],
            "passed": r["behavior"] and result["delivered"],
            "usd": result["usage"]["usd"],
            "ms": result["turns"][0]["elapsed_ms"],
            "rejected": rejected,
            "delta": r["delta"],
            "receipt": sha(folder / "result.json"),
        }
    if len(rows) != 100 or [k for k, v in rows.items() if v["usd"] is None] != [
        tuple(plan["order"][STOP - 1])
    ]:
        raise ValueError("unexpected missing receipts")
    summary = {
        "scope": "Independent behavior and delivery only. Content and claims pending review. Timeout retained, OpenCode charge unknown.",
        "registration": REGISTRATION,
        "instance": INSTANCE,
        "bootstrap": plan["bootstrap"],
        "exposure": exposure,
        "arms": metrics(rows, list(plan["cases"]), plan["bootstrap"]),
        "attempts": [{"order": key, **value} for key, value in rows.items()],
    }
    save(destination / "outcomes.json", summary)
    print(json.dumps(summary["arms"], indent=2))


def main():
    arg = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "settings", "registration"):
        arg.add_argument(name, type=Path)
    group = arg.add_mutually_exclusive_group()
    group.add_argument("--live", action="store_true")
    group.add_argument("--final", action="store_true")
    arg.add_argument("--review-dir", type=Path)
    arg.add_argument("--after-disk-stop", action="store_true")
    opts = arg.parse_args()
    root = opts.root.resolve()
    directory = opts.settings.resolve()
    cursor = DISK_STOP if opts.after_disk_stop else STOP
    plan, seen, versions, exposure = check(
        root, directory, opts.registration, 100 if opts.final else cursor
    )
    if opts.review_dir:
        if not opts.final:
            arg.error("--review-dir requires --final")
        os.umask(0o077)
        outcomes(root, opts.review_dir.resolve(), plan, exposure)
    if not opts.live:
        return
    if sys.platform != "darwin":
        raise SystemExit("wrong platform")
    os.umask(0o077)
    # Single-use claim outside the trial tree protects a partially run suffix.
    (directory / ("disk.claim" if opts.after_disk_stop else "suffix.claim")).touch(
        exist_ok=False
    )
    deadline = plan["started"] + plan["wall_seconds"]
    for name, rep, arm in plan["order"][cursor:]:
        while (
            shutil.disk_usage(root).free < 6 * 2**30 and time.time() + 1280 <= deadline
        ):
            time.sleep(15)
        if time.time() + 1280 > deadline:
            raise SystemExit("insufficient remaining time or disk")
        old = arm == "baseline"
        settings = directory / ("baseline.json" if old else "settings.json")
        client = "orch" if old else arm
        folder = root / f"{name}-{rep}-{arm}"
        window = {
            "order": [name, rep, arm],
            "start_ns": time.monotonic_ns(),
            "wall": time.time(),
            "load": os.getloadavg(),
            "disk_free": shutil.disk_usage(root).free,
        }
        task = plan["cases"][name]
        result = attempt(task, None, folder, settings, client, root / "config.yaml")
        window.update(end_ns=time.monotonic_ns(), load_end=os.getloadavg())
        save(folder / "window.json", window)
        usage = tally(folder / "meter", len(result["turns"]), plan["model"], seen)
        versions.update(usage["versions"])
        result.update(arm=arm, usage=usage, delivered=delivered(folder, task, result))
        save(folder / "result.json", result)
        print(name, rep, arm, result["status"], usage["issues"], flush=True)
        if (
            usage["issues"]
            or len(versions) != 1
            or result["status"] == "constraint_failed"
        ):
            raise SystemExit("inspect evidence before continuing")
    check(root, directory, opts.registration, 100)


if __name__ == "__main__":
    main()
