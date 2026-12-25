"""Check one diagnostic A rotation. No staging credit or automatic content grade."""

import json
import sys
from collections import Counter
from pathlib import Path

from a_campaign import CATALOG, HERE, SUITE, rotation
from a_receipts import ObservationReview, read, validated_reports
from a_replacement import attempt_dir
from action_trace import load
from exercise_stage import reconcile
from exercises import sha
from response_rounds import matched
from score import calls_in_order, collect, tally
from verification_coverage import evidence

REGISTRATION = "cc26b09787aaaa34646e755c62d48b1dab44b5302f0bdd901e309bd134d4351c"


def audit(root, ledger):
    # This diagnostic explicitly lists its sole worker. Public A scores
    # have their own registration and collection rules.
    record = root / "plan.json"
    plan = read(record)
    jobs = root / "jobs"
    arms = list(plan["clients"])
    entry_set = [r for r in rotation(plan["tasks"], arms) if r[1] == 1]
    if (
        sha(record) != REGISTRATION
        or plan["patch"] != sha(HERE.parent / "development/search-handoff.patch")
        or plan["order"] != entry_set
        or plan["task_workers"] != 1
        or plan["worker_tasks"] != [plan["tasks"]]
        or plan["suite"] != SUITE
        or plan["catalog"] != sha(CATALOG)
        or plan["precondition"]
        != sha(HERE.parent / "reports/2026-12-25-tool-surface.json")
        or (jobs / "stopped.json").exists()
    ):
        raise ValueError("missing or changed diagnostic")
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"]}
    attempts = validated_reports(jobs, plan, tasks, 1)
    if any(
        set(reports) != {(t, 1) for t in plan["tasks"]} for reports in attempts.values()
    ):
        raise ValueError("incomplete or extra attempts")
    review = ObservationReview(plan, tasks)
    trials = []
    totals = {arm: Counter() for arm in arms}
    paid = []
    seen = set()
    for entry in plan["order"]:
        task, rep, arm = entry
        peer = "orch" if arm == "baseline" else arm
        folder = attempt_dir(root, plan, entry)
        result = attempts[arm][task, rep]
        obs = review.inspect(jobs, entry, result, paid)
        if len(result["turns"]) != 1:
            raise ValueError("unexpected interaction")
        usage = tally(folder / "meter", 1, plan["model"], seen)
        if usage["issues"]:
            raise ValueError("unreconciled usage")
        meter = folder / "meter/turn-1.jsonl"
        raw = calls_in_order(meter)
        actions = load(folder, peer, 1)
        rounds = list(matched(raw, actions))
        checks = evidence(actions, raw, tasks[task]["checks"])
        counts = usage["observed"]
        metrics = {
            "eligible": int(obs["eligible_for_review"]),
            "target": checks.get("target", 0),
            "guard": checks.get("guard", 0),
            "requests": counts["requests"],
            "first_input": raw[0]["usage"]["input_tokens"],
            "uncached": usage["uncached"],
            "output": counts["output"],
            "tools": len(actions),
            "batched_requests": sum(len(batch) > 1 for _, _, batch in rounds),
            "poll_only": sum(kind == "poll_only" for kind, _, _ in rounds),
            "usd": usage["usd"],
        }
        totals[arm].update(metrics)
        trials.append(
            {
                **obs,
                "status": result["status"],
                "metrics": metrics,
                "calls": Counter(a.tool for a in actions),
                "result": sha(folder / "result.json"),
                "meter": sha(meter),
                "stdout": sha(folder / "turn-1/stdout.txt"),
            }
        )
    cost = reconcile(ledger, paid, plan["usd_cap"])
    if (
        len(paid) > plan["max_requests"]
        or abs(sum(x["usd"] for x in totals.values()) - cost) > 1e-8
        or not collect(jobs, catalog=CATALOG)["measurement_complete"]
    ):
        raise ValueError("missing evidence or billing mismatch")
    return {
        "registration": REGISTRATION,
        "scope": "Separate two-task development diagnostic. Eligibility requires manual review of scope, commands and final claims. Both prompts identify eligible files.",
        "requests": len(paid),
        "estimated_usd": cost,
        "totals": totals,
        "trials": trials,
    }


if __name__ == "__main__":
    print(json.dumps(audit(*map(Path, sys.argv[1:])), indent=2))
