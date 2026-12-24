"""Reconcile two-turn history trials and replay paired local selection decisions."""

import argparse
import os
import subprocess
from pathlib import Path

import a_campaign
import resume_history
from a_receipts import collect, read
from a_replacement import attempt_dir
from action_trace import EDITS, load
from exercises import HERE, save, sha
from paired_diagnostics import DRAWS, SEED, repair
from pending_panel import ARMS, summarize
from score import calls_in_order
from verification_rounds import audit

REGISTERED = HERE.parent / "reports/2026-12-24-resume-registered.json"


def resumed_usage(records):
    billed = [r for r in records if "reserved_usd" in r]
    if not billed or billed[0] is not records[0]:
        raise ValueError("missing resumed request")
    usage = billed[0]["usage"]
    total = usage["input_tokens"]
    cached = usage["input_tokens_details"]["cached_tokens"]
    if type(total) is not int or type(cached) is not int or not 0 <= cached <= total:
        raise ValueError("invalid resumed usage")
    return {"input": total, "cached": cached, "uncached": total - cached}


def exposure(folder, config, settings, instructions, observed, arm):
    # Native trials use the same jobs/workspace directory throughout a rotation.
    # Replay only after receipt collection, in temporary directories of equal length.
    width = len(str(config.parent.resolve() / "workspace").encode())
    shots = [
        resume_history.capture(folder, s, config, instructions, width) for s in settings
    ]
    if shots[int(arm == "orch")]["bytes"] != observed:
        raise ValueError("local projection request length differs from observed")
    earlier = load(folder, "orch", 1, expand_artifacts=False)
    current = load(folder, "orch", 2, expand_artifacts=False)
    return compare(shots, earlier, current)


def compare(shots, earlier, current):
    old, new = shots
    boundary = min((a.start for a in current if a.tool in EDITS), default=float("inf"))
    reads = resume_history.lines([a for a in current if a.start < boundary])
    repeated = reads & resume_history.lines(earlier)
    diff = set(old["deferred"]) - set(new["deferred"])
    lost = set(new["deferred"]) - set(old["deferred"])
    visible = [resume_history.lines(earlier, s["deferred"]) for s in shots]
    return {
        "before": old,
        "after": new,
        "restored": sorted(diff),
        "newly_deferred": sorted(lost),
        "dedicated_rereads": len(repeated),
        "rereads_visible_only_with_change": len(repeated & (visible[1] - visible[0])),
    }


def target(actions, records, checks):
    targets = {t for c in checks for t in c["fail_to_pass"]}
    if not targets:
        raise ValueError("missing targets")
    return (
        audit(actions, records, targets, {c["package"] for c in checks})["target_at"]
        is not None
    )


def analyze(root, registration, settings, recovered=None):
    plan = read(registration)
    from resume_recovered import CATALOG, joined

    catalog = a_campaign.CATALOG if recovered is None else CATALOG
    if (
        sha(registration) != sha(REGISTERED)
        or sha(catalog) != a_campaign.RESUME_CATALOG
        or plan["tasks"] != list(a_campaign.RESUME_TASKS)
        or list(plan["clients"]) != list(ARMS)
        or plan["bootstrap"] != {"unit": "task", "seed": SEED, "draws": DRAWS}
        or plan["turns"] != 160
        or plan["max_requests"] != 1920
    ):
        raise ValueError("wrong registration or harness")
    configs = [settings / "baseline.json", settings / "settings.json"]
    for arm, config in zip(("baseline", "orch"), configs, strict=True):
        if (
            sha(config) != plan["settings"][arm]
            or read(config)["identities"]["orch"] != plan["clients"][arm]
        ):
            raise ValueError("unregistered client")
    if recovered is None:
        receipt = collect(root, registration, settings / "ledger.jsonl")
        folders = {tuple(k): attempt_dir(root, plan, k) for k in plan["order"]}
        sources = dict.fromkeys(folders, root / "jobs/agent-config.yaml")
        recovery = None
    else:
        receipt, folders, sources, recovery = joined(root, plan, settings, recovered)
    tasks = {t["id"]: t for t in read(catalog)["tasks"]}
    instructions = subprocess.check_output(["git", "show", plan["base"] + ":AGENTS.md"])
    rows = []
    for obs in receipt["observations"]:
        name, rep, arm = (obs[k] for k in ("task", "repetition", "arm"))
        folder = folders[name, rep, arm]
        result = folder / "result.json"
        turns = read(result)["turns"]
        resumed = len(turns) == 2
        client = "orch" if arm == "baseline" else arm
        measured = [
            calls_in_order(folder / "meter" / f"turn-{i + 1}.jsonl")
            for i in range(len(turns))
        ]
        metrics = {
            "primary": obs["eligible_for_review"],
            "delivered": obs["delivered"],
            "verified": obs["verified"],
            "resumed": resumed,
            "requests": sum(
                "reserved_usd" in r for records in measured for r in records
            ),
            "eligible_with_target": False,
        }
        item = {
            "task": name,
            "repetition": rep,
            "arm": arm,
            "result": sha(result),
            "metrics": metrics,
        }
        if resumed:
            second = measured[1]
            item["resumed_usage"] = resumed_usage(second)
            if obs["eligible_for_review"]:
                metrics["eligible_with_target"] = target(
                    load(folder, client, 2), second, tasks[name]["checks"]
                )
            if client == "orch":
                replay = exposure(
                    folder,
                    sources[name, rep, arm],
                    configs,
                    instructions,
                    second[0]["request_bytes"],
                    arm,
                )
                item["replay"] = replay
                metrics.update(
                    changed=bool(replay["restored"] or replay["newly_deferred"]),
                    new_deferral=bool(replay["newly_deferred"]),
                )
        rows.append(item)
    if sum(r["metrics"]["requests"] for r in rows) != receipt["requests"]:
        raise ValueError("unmatched requests")
    return {
        "scope": "Development only. Paired replays are conditional on reaching turn two. File line diagnostics exclude shell reads. Direct verification counts eligible attempts with target observations after edits. Content and constraint review still required.",
        "registration": sha(registration),
        "recovery": recovery,
        "collector": sha(Path(__file__)),
        "sources": {
            name: sha(HERE / name)
            for name in (
                "a_receipts.py",
                "action_trace.py",
                "resume_history.py",
                "paired_diagnostics.py",
                "score.py",
                "verification_rounds.py",
                "pending_panel.py",
            )
        },
        "requests": receipt["requests"],
        "estimated_usd": receipt["estimated_usd"],
        "mechanical": repair(receipt),
        "panels": {
            k: summarize(rows, plan[k]) for k in ("original", "transfer", "tasks")
        },
        "observations": rows,
    }


if __name__ == "__main__":
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "settings", "output"):
        p.add_argument(key, type=Path)
    p.add_argument("--recovered", type=Path)
    opts = p.parse_args()
    if opts.output.exists():
        p.error("fresh output required")
    save(
        opts.output,
        analyze(opts.root, opts.registration, opts.settings, opts.recovered),
    )
