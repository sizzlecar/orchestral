"""Audit the retained two-turn prefix without treating it as a complete panel."""

import argparse
import subprocess
from collections import Counter
from pathlib import Path

from a_replacement import attempt_dir
from exercises import save, sha
from interrupted_rotation import audit, read
from resume_panel import REGISTERED, exposure, resumed_usage
from score import calls_in_order, check_turn
from workspace_trace import events


def inspect(root, settings):
    plan = read(REGISTERED)
    stop = REGISTERED.with_name("2026-12-24-development-interruption.json")
    proof = audit(root, settings / "ledger.jsonl", "resume")
    if proof != read(stop)["resume"]:
        raise ValueError("unexpected interruption")
    configs = [settings / "baseline.json", settings / "settings.json"]
    for arm, config in zip(("baseline", "orch"), configs, strict=True):
        if (
            sha(config) != plan["settings"][arm]
            or read(config)["identities"]["orch"] != plan["clients"][arm]
        ):
            raise ValueError("changed client")
    instructions = subprocess.check_output(["git", "show", plan["base"] + ":AGENTS.md"])
    rows = []
    totals = {arm: Counter() for arm in plan["clients"]}
    prompts = {}
    ids = set()
    for index, entry in enumerate(plan["order"][: -len(proof["recovery_order"])]):
        name, _rep, arm = entry
        folder = attempt_dir(root, plan, entry)
        state = folder / "meter"
        result = read(folder / "result.json")
        if len(result["turns"]) != 2:
            raise ValueError("missing turn")
        item = {"order": entry, "result": proof["results"][index]}
        stats = totals[arm]
        for i in (1, 2):
            digest = sha(folder / f"turn-{i}/prompt.txt")
            if prompts.setdefault((name, i), digest) != digest:
                raise ValueError("different prompts")
            calls = calls_in_order(state / f"turn-{i}.jsonl")
            changes = events(state, i)
            check_turn(
                read(state / f"turn-{i}.cleanup"),
                calls,
                changes,
                plan["limits"],
                plan["model"],
            )
            if i == 1 and changes:
                raise ValueError("write during inspection")
            for call in calls:
                if "reserved_usd" not in call:
                    continue
                key = call["response_id"]
                if not key or key in ids:
                    raise ValueError("unmatched response")
                ids.add(key)
                stats["requests"] += 1
                stats["estimated_usd"] += call["estimated_usd"]
        stats["resumed"] += 1
        item["second_start"] = resumed_usage(calls)
        stats.update(item["second_start"])
        if arm in {"baseline", "orch"}:
            replay = exposure(
                folder,
                root / "jobs/agent-config.yaml",
                configs,
                instructions,
                calls[0]["request_bytes"],
                arm,
            )
            item["replay"] = replay
            stats["restored_attempts"] += bool(replay["restored"])
            stats["restored_batches"] += len(replay["restored"])
            stats["newly_deferred"] += len(replay["newly_deferred"])
            stats["additional_calls_visible"] += (
                replay["after"]["visible_calls"] - replay["before"]["visible_calls"]
            )
            for k in ("dedicated_rereads", "rereads_visible_only_with_change"):
                stats[k] += replay[k]
        rows.append(item)
    for group in totals.values():
        group["estimated_usd"] = round(group["estimated_usd"], 10)
    return {
        "scope": "Intact blocks only. Input and cache counts cover the first resumed request only. Prices cover both turns. Replays compare the same journal locally, with no external model calls. No task credit or primary verdict.",
        "driver": sha(Path(__file__)),
        "read_evidence": "Dedicated file_read inline bodies only. Archived payloads are verified but not expanded.",
        "sources": {
            script: sha(Path(__file__).with_name(script))
            for script in ("resume_panel.py", "resume_history.py", "action_trace.py")
        },
        "registration": sha(REGISTERED),
        "stop": sha(stop),
        "totals": totals,
        "rows": rows,
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for field in ("root", "settings", "output"):
        p.add_argument(field, type=Path)
    opts = p.parse_args()
    save(opts.output, inspect(opts.root, opts.settings))
