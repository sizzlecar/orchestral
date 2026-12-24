"""Audit one complete A campaign with no exclusions or replacement attempts."""

import argparse
import math
import os
from pathlib import Path

import a_campaign
import a_panel
import a_receipts
import paired_diagnostics
import resume_evidence
from a_receipts import read
from a_replacement import attempt_dir
from exercises import save, sha
from score import quantile


def host_load(root, plan, arms):
    """Describe host conditions at launch, without filtering or rescoring runs."""
    samples, cpus, passed = [], set(), {}
    for arm, rows in arms.items():
        passed[arm] = {(r["task"], r["repetition"]) for r in rows if r["automated"]}
    for entry in plan["order"]:
        folder = attempt_dir(root, plan, entry)
        turns = read(folder / "result.json")["turns"]
        for turn in range(1, len(turns) + 1):
            path = folder / "meter" / f"turn-{turn}.host"
            sample = read(path)
            cpu, load, free = sample["cpu_count"], sample["load"], sample["free"]
            if (
                type(cpu) is not int
                or cpu <= 0
                or type(free) is not int
                or free < 0
                or not isinstance(load, list)
                or len(load) != 3
                or not all(
                    type(x) in (int, float) and math.isfinite(x) and x >= 0
                    for x in load
                )
            ):
                raise ValueError("invalid host sample")
            cpus.add(cpu)
            samples.append(
                {
                    "order": entry,
                    "turn": turn,
                    "load": load,
                    "free": free,
                    "sha256": sha(path),
                }
            )
    if len(cpus) != 1:
        raise ValueError("different logical CPU counts")

    def describe(arm, paired=None):
        values = [
            row["load"][0]
            for row in samples
            if row["order"][2] == arm
            and (paired is None or tuple(row["order"][:2]) in paired)
        ]
        return {
            "turns": len(values),
            "p50": quantile(values, 0.5),
            "p95": quantile(values, 0.95),
        }

    common = {}
    for opponent in arms:
        if opponent != "orch":
            pairs = passed["orch"] & passed[opponent]
            common[opponent] = {
                "attempt_pairs": len(pairs),
                "orch": describe("orch", pairs),
                "peer": describe(opponent, pairs),
            }
    return {
        "scope": "One-minute system load at each turn start. Not CPU utilization. Descriptive only. No exclusions or latency adjustments.",
        "cpu_count": cpus.pop(),
        "all": {arm: describe(arm) for arm in arms},
        "common_automated_success": common,
        "samples": samples,
    }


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


def command_environment(plan, probe):
    """Keep observations from unequal or untested profiles out of formal comparisons."""
    result = {
        "scope": "Offline Cargo reuse, listener denial and fresh PTY checks only. No release verdict or exclusions.",
        "status": "unverified",
    }
    if probe is None:
        return result
    records = read(probe)
    if set(records) != set(plan["clients"]) or set(records) != {
        "orch",
        "pi",
        "opencode",
    }:
        raise ValueError("need all three native clients")
    expected = {
        "denied_loopback_listener": True,
        "fresh_terminal": True,
        "two_tests_passed": True,
        "xcrun_warning": False,
        "dependency_reused": True,
        "local_requests": 2,
        "workspace_events": 0,
        "exit_code": 0,
    }
    failures = {}
    for arm, row in records.items():
        if (
            row["binary_sha256"] != plan["clients"][arm]["sha256"]
            or row["driver_sha256"] != plan["native"]["native.py"]
            or row["profile_sha256"] != plan["client_cargo_sha256"]
        ):
            raise ValueError(
                "probe and campaign use different binaries, driver or profile"
            )
        missing = [
            k
            for k, v in expected.items()
            if type(row.get(k)) is not type(v) or row[k] != v
        ]
        if missing:
            failures[arm] = missing
    locks = {r["lock_sha256"] for r in records.values()}
    if len(locks) != 1 or any(
        len(k) != 64 or any(c not in "0123456789abcdef" for c in k) for k in locks
    ):
        raise ValueError("unverified probe dependency set")
    result.update(
        probe=sha(probe),
        failures=failures,
        status="failed" if failures else "checks_passed",
    )
    return result


def collect(root, registration, runner, settings, private_review, command_probe=None):
    plan = read(registration)
    # Older frozen serial drivers have no task_workers parameter.
    schedule = {"task_workers": plan["task_workers"]} if "task_workers" in plan else {}
    if plan != a_campaign.design(runner, settings, None, **schedule):
        raise ValueError("changed runner, client, driver or registration")
    ledger = settings.parent / "ledger.jsonl"
    receipt = a_receipts.collect(root, registration, ledger)
    arms, cost = admitted(plan, receipt, read(root / "exit.json")["runner_exit"])
    inspection = {
        t["id"] for t in read(a_campaign.CATALOG)["tasks"] if t.get("inspect_first")
    }
    result = {
        "amendment": None,
        "command_environment": command_environment(plan, command_probe),
        "collector": sha(Path(__file__)),
        "panel": sha(Path(a_panel.__file__)),
        "receipts": sha(Path(a_receipts.__file__)),
        "ledger": sha(ledger),
        "model_versions": receipt["mechanical"]["versions"],
        "host_load": host_load(root, plan, arms),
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
    if "task_workers" in plan:
        result["task_workers"] = plan["task_workers"]
        result["worker_tasks"] = plan["worker_tasks"]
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
    ap.add_argument("--command-probe", type=Path)
    args = ap.parse_args()
    if args.private_review.exists() or args.report.exists():
        ap.error("fresh review and report paths required")
    report = collect(
        args.root,
        args.registration,
        args.runner,
        args.settings,
        args.private_review,
        args.command_probe,
    )
    save(args.report, report)
