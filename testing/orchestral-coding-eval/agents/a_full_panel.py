"""Audit one complete A campaign with no exclusions or replacement attempts."""

import argparse
import os
from pathlib import Path

import a_campaign
import a_panel
import a_receipts
import paired_diagnostics
import resume_evidence
from a_receipts import read
from exercises import save, sha


def admitted(plan, receipt, runner_exit):
    measured = receipt["mechanical"]
    lookup = a_panel.keyed(measured, plan["order"])
    arms = {k: [] for k in plan["clients"]}
    for entry, obs in zip(plan["order"], receipt["observations"], strict=True):
        task, rep, arm = entry
        row = lookup[task, rep, arm]
        if (
            [obs["task"], obs["repetition"], obs["arm"]] != entry
            or obs.get("replacement", False)
            or obs["eligible_for_review"] is not row["automated"]
            or obs["verified"] is not row["patch"]
            or obs["delivered"] is not row["delivered"]
        ):
            raise ValueError("admission disagrees with the original observation")
        arms[arm].append(row)
    failed = any(r["status"] != "passed" for r in lookup.values())
    if type(runner_exit) is not int or runner_exit != int(failed):
        raise ValueError("unexpected runner exit")
    cost = a_panel.exposure(lookup.values())
    if (
        receipt["recorded"] != cost["attempts"]
        or receipt["requests"] != cost["requests"]
        or abs(receipt["estimated_usd"] - cost["estimated_usd"]) > 1e-8
        or cost["requests"] > plan["max_requests"]
        or cost["estimated_usd"] > plan["usd_cap"]
    ):
        raise ValueError("inconsistent or out-of-budget charges")
    return arms, cost


def collect(root, registration, runner, settings, private_review):
    plan = read(registration)
    if plan != a_campaign.design(runner, settings, None):
        raise ValueError("changed runner, client, driver or registration")
    ledger = settings.parent / "ledger.jsonl"
    receipt = a_receipts.collect(root, registration, ledger)
    arms, cost = admitted(plan, receipt, read(root / "exit.json")["runner_exit"])
    inspection = {
        t["id"] for t in read(a_campaign.CATALOG)["tasks"] if t.get("inspect_first")
    }
    result = {
        "amendment": None,
        "collector": sha(Path(__file__)),
        "panel": sha(Path(a_panel.__file__)),
        "receipts": sha(Path(a_receipts.__file__)),
        "ledger": sha(ledger),
        "model_versions": receipt["mechanical"]["versions"],
        "accounting": {
            "charged": cost,
            "admitted": cost,
            "excluded": a_panel.exposure([]),
        },
        "followup": a_panel.followup(root, plan, arms, inspection, {}),
        "followup_collector": sha(Path(resume_evidence.__file__)),
        "summary": {
            arm: a_panel.summary(rows, plan["tasks"]) for arm, rows in arms.items()
        },
        **paired_diagnostics.repair(receipt),
    }
    result["verification_evidence"] = a_panel.review_attempts(
        root, plan, receipt["observations"], {}, private_review
    )
    return result


if __name__ == "__main__":
    os.umask(0o077)
    ap = argparse.ArgumentParser(description=__doc__)
    for name in (
        "root",
        "registration",
        "runner",
        "settings",
        "private_review",
        "report",
    ):
        ap.add_argument(name, type=Path)
    args = ap.parse_args()
    if args.private_review.exists() or args.report.exists():
        ap.error("fresh review and report paths required")
    report = collect(
        args.root, args.registration, args.runner, args.settings, args.private_review
    )
    save(args.report, report)
