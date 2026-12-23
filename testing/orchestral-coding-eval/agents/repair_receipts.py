"""Reconcile the original local B panel with its one infrastructure replacement."""

import argparse
import json
import os
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from exercise_receipts import collect, read
from exercises import holdout, save, sha
from holdout_batch import GRADER, replay
from repair_panel import amendment, total_exposure
from score import read_lines


def distinct_attempts(original, replacement, order, affected, interrupted, exposure):
    """Check client, native session and upstream identities across ledgers."""
    identities = {
        k: set()
        for k in ("session", "native", "id", "response_id", "provider_request_id")
    }

    def remember(field, identity):
        if not identity or identity in identities[field]:
            raise ValueError("missing or reused identity across panels")
        identities[field].add(identity)

    def record(root, key, incomplete=False):
        path = root / "-".join(map(str, key)) / "meter"
        remember("session", read(path / "manifest.json")["session"])
        if not incomplete or (path / "turn-1.session").exists():
            remember("native", read(path / "turn-1.session")["session"])
        for log in path.glob("turn-*.jsonl"):
            for call in read_lines(log):
                if "reserved_usd" in call:
                    for field in ("id", "provider_request_id", "response_id"):
                        remember(field, call[field])

    continuation = read(original / "plan.json")["campaign"]["continuation"]
    if sha(interrupted / "ledger.jsonl") != continuation["ledger"]:
        raise ValueError("incorrect interrupted panel")
    for i in continuation["voided"]:
        record(interrupted, order[i], True)
    for key in order:
        record(original, key)
    for key in affected:
        record(replacement, key)
    if len(identities["id"]) != exposure["requests"]:
        raise ValueError("incorrect number of paid calls")


def probe(args):
    return replay(*args)


def combined(prior, original, checks, folder, stage, root, registered, interrupted):
    meta = amendment(prior, original, checks, folder, stage)
    if meta != read(registered):
        raise ValueError("different replacement design")
    campaign = meta["campaign"]
    receipt = collect(root, folder, registered)
    if not receipt["metering_complete"] or receipt["recorded"] != 120:
        raise ValueError("incomplete paired replacement")
    exposure = total_exposure(meta, receipt)
    original_order = read(original)["order"]
    distinct_attempts(prior, root, original_order, meta["order"], interrupted, exposure)
    old = read(checks)
    cases = holdout(folder)
    with ProcessPoolExecutor(max_workers=2) as pool:
        updated = list(
            pool.map(
                probe,
                [
                    (root, folder, cases[row["task"]], row)
                    for row in receipt["attempts"]
                ],
            )
        )
    # Combine by position only after proving that this is the same ordered
    # prefix. All original repairs are excluded, even if a new result is worse.
    if meta["order"] != original_order[:120]:
        raise ValueError("repair order changed")
    rows = updated + old["attempts"][120:]
    if [[r["task"], r["repetition"], r["client"]] for r in rows] != original_order:
        raise ValueError("unexpected grafted observation")
    summary = {
        "scope": "Local B independent checks and delivery only. Constraints and final claims require review.",
        "original": sha(original),
        "original_checks": sha(checks),
        "replacement": sha(registered),
        "replacement_plan": receipt["plan_digest"],
        "grader": GRADER,
        "exposure_including_voided": exposure,
        "replaced": len(updated),
        "unresolved": sum(r["verification"]["behavior"] is None for r in rows),
        "outcomes": {},
    }
    for label, panel in [("repair", rows[:120]), ("feature", rows[120:])]:
        summary["outcomes"][label] = {}
        for arm in campaign["clients"]:
            sample = [r for r in panel if r["client"] == arm]
            if len(sample) != 40:
                raise ValueError("unbalanced sample")
            summary["outcomes"][label][arm] = {
                "observed": len(sample),
                "scope_rejected": sum(
                    bool(r["verification"].get("violation")) for r in sample
                ),
                "behavior": sum(r["verification"]["behavior"] is True for r in sample),
                "delivered_and_checked": sum(
                    r["delivery"] and r["verification"]["behavior"] is True
                    for r in sample
                ),
            }
    return {**summary, "attempts": rows}


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for field in (
        "prior",
        "original",
        "checks",
        "folder",
        "stage",
        "root",
        "registered",
        "interrupted",
        "private",
    ):
        parser.add_argument(field, type=Path)
    args = vars(parser.parse_args())
    private = args.pop("private")
    if private.exists():
        parser.error("choose a fresh private output path")
    report = combined(**{k: v.resolve() for k, v in args.items()})
    save(private, report)
    report.pop("attempts")
    print(json.dumps(report, indent=2))
    if report["unresolved"]:
        raise SystemExit("unresolved independent checks")
