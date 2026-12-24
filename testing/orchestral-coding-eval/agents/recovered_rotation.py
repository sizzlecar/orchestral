"""Verify completed replacement blocks without rewriting interrupted receipts."""

import argparse
import hashlib
import json
import tempfile
from itertools import groupby
from pathlib import Path

from a_campaign import rotation
from a_receipts import _collect, read
from a_replacement import attempt_dir
from exercises import HERE, save, sha
from interrupted_rotation import audit
from score import calls_in_order, turn_paths

STOP = HERE.parent / "reports/2026-12-24-development-interruption.json"


def derive(original, group, registration):
    """Local numbering restarts at one. The first block fixes the client order."""
    if not group:
        raise ValueError("empty replacement")
    task, start, _ = group[0]
    width = len(original["clients"])
    arms = [entry[2] for entry in group[:width]]
    if len(group) % width or set(arms) != set(original["clients"]):
        raise ValueError("invalid replacement arms")
    repetitions = len(group) // width
    local = [r for r in rotation([task], arms) if r[1] <= repetitions]
    if group != [[name, rep + start - 1, arm] for name, rep, arm in local]:
        raise ValueError("changed order or repetitions")
    if registration["order"] != group:
        raise ValueError("wrong logical order")
    seconds = registration["remaining_seconds"]
    if type(seconds) is not int or not 0 < seconds < original["wall_seconds"]:
        raise ValueError("invalid remaining time")
    return {
        **original,
        "clients": {k: original["clients"][k] for k in arms},
        "tasks": [task],
        "order": local,
        "wall_seconds": seconds,
    }, repetitions


def check_window(start, deadline, launched, remaining, finished):
    if not start <= launched <= finished <= deadline or launched + remaining > deadline:
        raise ValueError("recovery outside original wall time")


def check_group(folder, plan, repeats, catalog, new_events):
    # The unmodified collector expects one local plan and a standalone ledger.
    # Only the job directory is linked. Both views are derived, not registrations.
    with tempfile.TemporaryDirectory() as tmp:
        scratch = Path(tmp)
        (scratch / "jobs").symlink_to(
            (folder / "jobs").resolve(), target_is_directory=True
        )
        save(scratch / "plan.json", plan)
        journal = scratch / "ledger.jsonl"
        journal.write_bytes(new_events)
        return _collect(
            scratch, scratch / "plan.json", journal, repeats, catalog=catalog
        )


def audit_recovery(kind, root, ledger, recovered):
    name = "foreground-coding" if kind == "coding" else "resume"
    proof = audit(root, ledger, name)
    if proof != read(STOP)[kind]:
        raise ValueError("changed interruption")
    plan = read(root / "plan.json")
    catalog = HERE.parent / (
        "tasks.json" if kind == "coding" else "development/resume-transport.json"
    )
    if sha(catalog) != plan["catalog"]:
        raise ValueError("wrong suite")
    prefix = ledger.read_bytes()
    full = (recovered / "settings/ledger.jsonl").read_bytes()
    if not full.startswith(prefix):
        raise ValueError("changed initial ledger")
    prior = proof["known_usd"] + proof["reserved_not_settled_usd"]
    requests = proof["stop"]["request_starts"]
    rows = []
    receipts = []
    keys = {json.loads(row)["id"] for row in prefix.splitlines()}
    used = 0
    start = (root / "plan.json").stat().st_mtime
    deadline = start + plan["wall_seconds"]
    for task, items in groupby(proof["recovery_order"], key=lambda e: e[0]):
        group = list(items)
        folder = recovered / task
        recovery = read(folder / "recovery.json")
        if (
            recovery["original"] != proof["registration"]
            or recovery["ledger_before"] != hashlib.sha256(prefix).hexdigest()
        ):
            raise ValueError("changed registration or ledger boundary")
        local, count = derive(plan, group, recovery)
        done = read(folder / "exit.json")
        check_window(
            start,
            deadline,
            (folder / "recovery.json").stat().st_mtime,
            local["wall_seconds"],
            (folder / "exit.json").stat().st_mtime,
        )
        if (folder / "jobs/stopped.json").exists():
            raise ValueError("incomplete replacement")
        calls = []
        for entry in local["order"]:
            for path in turn_paths(attempt_dir(folder, local, entry)):
                calls.extend(c for c in calls_in_order(path) if "reserved_usd" in c)
        interval = b"".join(
            full[len(prefix) :].splitlines(keepends=True)[: 2 * len(calls)]
        )
        prefix += interval
        if hashlib.sha256(prefix).hexdigest() != done["ledger_after"] or any(
            c["id"] in keys for c in calls
        ):
            raise ValueError("unmatched ledger or reused charge")
        keys.update(c["id"] for c in calls)
        local["usd_cap"] = plan["usd_cap"] - prior - used
        local["max_requests"] = plan["max_requests"] - requests
        receipt = check_group(folder, local, count, catalog, interval)
        failed = any(
            attempt["status"] != "passed"
            for items_by_arm in receipt["mechanical"]["attempts"].values()
            for attempt in items_by_arm
        )
        if done["runner_exit"] != int(failed):
            raise ValueError("unexpected runner exit")
        requests += receipt["requests"]
        used += receipt["estimated_usd"]
        receipts.append(
            {
                "recovery": sha(folder / "recovery.json"),
                "exit": sha(folder / "exit.json"),
                "requests": receipt["requests"],
                "usd": receipt["estimated_usd"],
            }
        )
        for logical, entry, obs in zip(
            group, local["order"], receipt["observations"], strict=True
        ):
            attempt = attempt_dir(folder, local, entry)
            (mech,) = [
                r
                for r in receipt["mechanical"]["attempts"][entry[2]]
                if r["repetition"] == entry[1]
            ]
            if mech["automated"] != obs["eligible_for_review"]:
                raise ValueError("disagreement between checks")
            rows.append(
                {
                    "order": logical,
                    "local": entry,
                    "result": sha(attempt / "result.json"),
                    "automated": mech["automated"],
                    "delivered": obs["delivered"],
                    "verified": obs["verified"],
                    "elapsed_ms": mech["ms"],
                    "usd": mech["usage"]["usd"],
                }
            )
    if (
        prefix != full
        or requests > plan["max_requests"]
        or prior + used > plan["usd_cap"]
    ):
        raise ValueError("unaccounted ledger or cap exceeded")
    return {
        "scope": "Replacement blocks only. Local repetitions mapped to original slots. Retain all original spending and open reserves separately. Automated outcomes require review.",
        "interruption": sha(STOP),
        "registration": proof["registration"],
        "driver": sha(Path(__file__)),
        "sources": {
            n: sha(HERE / n)
            for n in ("score.py", "a_receipts.py", "interrupted_rotation.py")
        },
        "starts_including_interruption": requests,
        "settled_including_displaced_usd": round(proof["known_usd"] + used, 10),
        "original_unsettled_reserve_usd": proof["reserved_not_settled_usd"],
        "parts": receipts,
        "rows": rows,
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("kind", choices=["coding", "resume"])
    for arg in ("root", "ledger", "recovered", "output"):
        p.add_argument(arg, type=Path)
    args = p.parse_args()
    save(args.output, audit_recovery(args.kind, args.root, args.ledger, args.recovered))
