"""Rebuild the registered A rotation after its single infrastructure replacement."""

import argparse
import math
import os
from collections import Counter
from pathlib import Path

import a_receipts
import a_replacement
import paired_diagnostics
import repair_review
import resume_evidence
from a_receipts import read
from exercises import HERE, save, sha
from score import calls_in_order, measured, quantile, summarize
from workspace_trace import events


def keyed(report, order):
    if not report["measurement_complete"]:
        raise ValueError("incomplete measurement")
    result = {}
    for arm, rows in report["attempts"].items():
        for row in rows:
            key = row["task"], row["repetition"], arm
            if key in result or not measured(row):
                raise ValueError("duplicated or invalid attempt")
            result[key] = row
    if len(result) != len(order) or set(result) != set(map(tuple, order)):
        raise ValueError("attempts do not cover the registered order")
    return result


def exposure(rows):
    return {
        "attempts": len(rows),
        "requests": sum(r["usage"]["observed"]["requests"] for r in rows),
        "estimated_usd": round(math.fsum(r["usage"]["usd"] for r in rows), 10),
    }


def combine(plan, amendment, original, replay):
    """Keep original logical repetitions even though isolated jobs start at one."""
    order = a_replacement.group(plan, amendment["index"])
    old = original["mechanical"]
    new = replay["replacement"]["mechanical"]
    if (
        amendment["original"] != original["registration"]
        or amendment["order"] != order
        or old["versions"] != new["versions"]
        or old["clients"] != new["clients"]
    ):
        raise ValueError("registration, rotation or client identity changed")
    rows = keyed(old, plan["order"])
    extra = keyed(new, [[task, 1, arm] for task, _, arm in order])
    excluded = []
    for task, rep, arm in order:
        excluded.append(rows[task, rep, arm])
        rows[task, rep, arm] = {**extra[task, 1, arm], "repetition": rep}
    effective = exposure(rows.values())
    invalid = exposure(excluded)
    charged = exposure([*rows.values(), *excluded])
    if (
        charged["requests"] != replay["charged_requests"]
        or abs(charged["estimated_usd"] - replay["charged_usd"]) > 1e-8
        or charged["requests"] > plan["max_requests"]
        or charged["estimated_usd"] > plan["usd_cap"]
    ):
        raise ValueError("inconsistent or out-of-budget charges")
    arms = {arm: [] for arm in plan["clients"]}
    for entry, obs in zip(plan["order"], replay["observations"], strict=True):
        task, rep, arm = entry
        row = rows[task, rep, arm]
        if (
            [obs["task"], obs["repetition"], obs["arm"]] != entry
            or obs.get("replacement", False) is not (entry in order)
            or obs["eligible_for_review"] is not row["automated"]
            or obs["verified"] is not row["patch"]
            or obs["delivered"] is not row["delivered"]
        ):
            raise ValueError("observation disagrees with admitted attempt")
        arms[arm].append(row)
    return arms, {"admitted": effective, "excluded": invalid, "charged": charged}


def summary(rows, tasks):
    sample = {(name, n) for name in tasks for n in range(1, 6)}
    by_key = {(r["task"], r["repetition"]): r for r in rows}
    if len(rows) != len(sample) or set(by_key) != sample:
        raise ValueError("expected five repetitions per task")
    stats = summarize(by_key, sample)
    observations = [r["usage"]["observed"] for r in rows]
    totals = {}
    for key in sorted(set().union(*observations)):
        values = [o.get(key, 0) for o in observations]
        totals[key] = None if None in values else sum(values)
    return {
        **stats,
        "meter": totals,
        "all_attempts_ms": {
            str(q): quantile([r["ms"] for r in rows], q) for q in (0.5, 0.95)
        },
        "rates": {
            k: math.fsum(t["rates"][k] for t in stats["per_task"].values()) / len(tasks)
            for k in ("pass@1", "pass^3", "pass@3")
        },
        "inspection_mutations": sum(r["inspection_mutation"] for r in rows),
    }


def followup(root, plan, arms, tasks, replacements):
    """Keep inspection failures in the denominator, even when no second turn ran."""
    counts = {arm: Counter() for arm in arms}
    for arm, rows in arms.items():
        for row in rows:
            name = row["task"]
            if name not in tasks:
                continue
            folder = a_replacement.attempt_dir(
                root, plan, (name, row["repetition"], arm)
            )
            original = folder
            folder = replacements.get((name, row["repetition"], arm), folder)
            meter = folder / "meter"
            turns = read(folder / "result.json")["turns"]
            target = counts[arm]
            target["attempts"] += 1
            target["inspection_mutations"] += int(bool(events(meter, 1)))
            if len(turns) != 2:
                if row["automated"] or len(turns) != 1:
                    raise ValueError("invalid early end of continuation")
                continue
            prompts = [(folder / f"turn-{i}/prompt.txt").read_text() for i in (1, 2)]
            if original != folder and any(
                (original / f"turn-{i}/prompt.txt").read_text() != prompt
                for i, prompt in enumerate(prompts, 1)
            ):
                raise ValueError("replacement continuation prompt changed")
            paid = [
                r for r in calls_in_order(meter / "turn-2.jsonl") if "reserved_usd" in r
            ]
            evidence = resume_evidence.message_evidence(arm, prompts, paid)
            target.update(evidence)
            target["checked_and_linked"] += int(
                row["automated"] and evidence["both_in_first_request"]
            )
        if counts[arm]["attempts"] != len(tasks) * 5:
            raise ValueError("incomplete inspection panel")
    return counts


def review_attempts(root, plan, observations, replacements, output):
    """Read physical trial 1 for a replacement, retaining its logical rotation key."""
    tasks = {t["id"]: t for t in read(HERE.parent / "tasks.json")["tasks"]}
    entries = {arm: [] for arm in plan["clients"]}
    used = set()
    for entry, obs in zip(plan["order"], observations, strict=True):
        actual = tuple(entry)
        name, rep, arm = actual
        if actual != (obs["task"], obs["repetition"], obs["arm"]):
            raise ValueError("misordered review observation")
        if actual in replacements:
            folder = replacements[actual]
            physical = {**obs, "repetition": 1}
            used.add(actual)
        else:
            folder = a_replacement.attempt_dir(root, plan, entry)
            physical = obs
        if obs.get("replacement", False) is not (actual in replacements):
            raise ValueError("unverified review replacement")
        packet, key = repair_review.packet(folder, tasks[name], arm, physical)
        key["key"] = f"{name}-{rep}-{arm}"
        key["replacement"] = actual in replacements
        entries[arm].append((packet, key))
    if used != set(replacements):
        raise ValueError("unused review replacement")
    repair_review.export([e for group in entries.values() for e in group], output)
    return {
        "scope": "Direct named tests after recorded edits only. Review of command scope, constraints and answers remains pending.",
        "source": {
            name: sha(HERE / name)
            for name in (
                "repair_review.py",
                "action_trace.py",
                "native_evidence.py",
                "review_packets.py",
            )
        },
        "arms": {k: repair_review.summarize(v) for k, v in entries.items()},
    }


def collect(opts):
    plan, record = read(opts.original), read(opts.receipt)
    opts.index = record["index"]
    if a_replacement.registration(opts) != record:
        raise ValueError("use the registered driver and amendment")
    original = a_receipts.collect(
        opts.root, opts.original, opts.settings.parent / "ledger.jsonl"
    )
    replay = a_replacement.assess(opts, record, original)
    if replay != read(opts.output / "reconciled.json"):
        raise ValueError("replacement no longer matches archived review")
    arms, costs = combine(plan, record, original, replay)
    inspection = {
        r["id"]
        for r in read(HERE.parent / "tasks.json")["tasks"]
        if r.get("inspect_first")
    }
    if len(inspection) != 2:
        raise ValueError("expected two inspection tasks")
    replacements = {
        (name, rep, arm): a_replacement.attempt_dir(
            opts.output, record["isolated"], (name, 1, arm)
        )
        for name, rep, arm in record["order"]
    }
    receipt = {
        "registration": original["registration"],
        "recorded": original["recorded"],
        "observations": replay["observations"],
        "mechanical": {"measurement_complete": True, "attempts": arms},
    }
    results = {
        "amendment": replay["amendment"],
        "collector": sha(Path(__file__)),
        "model_versions": original["mechanical"]["versions"],
        "accounting": costs,
        "followup": followup(opts.root, plan, arms, inspection, replacements),
        "followup_collector": sha(Path(resume_evidence.__file__)),
        "summary": {arm: summary(rows, plan["tasks"]) for arm, rows in arms.items()},
        **paired_diagnostics.repair(receipt),
    }
    if opts.private_review:
        results["verification_evidence"] = review_attempts(
            opts.root, plan, replay["observations"], replacements, opts.private_review
        )
    return results


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for field in (
        "root",
        "original",
        "runner",
        "settings",
        "output",
        "receipt",
        "report",
    ):
        parser.add_argument(field, type=Path)
    parser.add_argument("--private-review", type=Path)
    args = parser.parse_args()
    if args.report.exists():
        parser.error("new report path required")
    save(args.report, collect(args))
