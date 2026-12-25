"""Check one diagnostic A rotation. No staging credit or automatic content grade."""

import hashlib
import json
import sys
from collections import Counter
from pathlib import Path

from a_campaign import CATALOG, HERE, SUITE, rotation
from a_receipts import ObservationReview, read, validated_reports
from a_replacement import attempt_dir
from action_trace import load
from edit_navigation import navigation
from exercise_stage import reconcile
from exercises import sha
from meter import PRICES
from response_rounds import matched
from score import calls_in_order, collect, comparison_identity, tally
from verification_coverage import evidence

REGISTRATION = "cc26b09787aaaa34646e755c62d48b1dab44b5302f0bdd901e309bd134d4351c"
NAVIGATION = "cbb957d36b2e3d031652841eacd4be5db7f38df49e1cfa3657c5e549ed7d1eb5"
SUPPLEMENT = "4cd5286fdf876f730264edaf1872046813715232343e57662bf0de4c0a6143ae"


def check_prefix(ledger, digest):
    state = hashlib.sha256()
    for line in ledger.read_bytes().splitlines(keepends=True):
        state.update(line)
        if state.hexdigest() == digest:
            return
    raise ValueError("missing original ledger prefix")


def navigation_segments(root, ledger, plan):
    second = root.parent / "suffix"
    extra = read(second / "plan.json")
    if (
        sha(second / "plan.json") != SUPPLEMENT
        or any(extra[k] != v for k, v in plan.items())
        or extra["predecessor"] != NAVIGATION
        or extra["completed_prefixes"] != [4, 0]
        or extra["suffix_order"] != plan["order"][4:]
        or read(root / "jobs/stopped.json") != extra["stopped"]
        or extra["stopped"]["completed_attempts"] != 4
        or (second / "jobs/stopped.json").exists()
    ):
        raise ValueError("unregistered or incomplete continuation")
    check_prefix(ledger, extra["prior_ledger_sha256"])
    return [(root, plan, plan["tasks"][:1]), (second, extra, plan["tasks"][1:])]


def cache_breakdown(model, first, usage):
    """Reprice only cache hits on request one as writes, keeping the trace fixed."""
    counts = usage["observed"]
    detail = first["usage"]["input_tokens_details"]
    reads = detail["cached_tokens"]
    _, read_rate, write_rate, _ = PRICES[model]
    return {
        "first_cached": reads,
        "first_writes": detail.get("cache_write_tokens", 0),
        "later_uncached": counts["later_uncached"],
        "cached": counts["cached"],
        "cache_writes": counts["cache_write"],
        "usd_if_first_hits_written": usage["usd"]
        + reads * (write_rate - read_rate) / 1_000_000,
    }


def observed_requests(raw, actions, timed_out):
    # A killed client can lack the final tool result. Keep every charged
    # request in tally and never infer execution or verification from a proposal.
    if timed_out and raw and raw[-1].get("calls"):
        names = raw[-1]["calls"]
        if len(actions) + len(names) == sum(len(r.get("calls", [])) for r in raw):
            list(matched(raw[:-1], actions))
            return raw[:-1], names
    return raw, []


def audit(root, ledger, *, edit_navigation=False):
    # This diagnostic explicitly lists its sole worker. Public A scores
    # have their own registration and collection rules.
    record = root / "plan.json"
    plan = read(record)
    jobs = root / "jobs"
    arms = list(plan["clients"])
    entry_set = [r for r in rotation(plan["tasks"], arms) if r[1] == 1]
    registration = NAVIGATION if edit_navigation else REGISTRATION
    if edit_navigation:
        if plan["precondition"] != REGISTRATION:
            raise ValueError("changed predecessor")
    elif plan["patch"] != sha(HERE.parent / "development/search-handoff.patch") or plan[
        "precondition"
    ] != sha(HERE.parent / "reports/2026-12-25-tool-surface.json"):
        raise ValueError("changed search experiment")
    if (
        sha(record) != registration
        or plan["order"] != entry_set
        or plan["task_workers"] != 1
        or plan["worker_tasks"] != [plan["tasks"]]
        or plan["suite"] != SUITE
        or plan["catalog"] != sha(CATALOG)
        or (not edit_navigation and (jobs / "stopped.json").exists())
    ):
        raise ValueError("missing or changed diagnostic")
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"]}
    segments = (
        navigation_segments(root, ledger, plan)
        if edit_navigation
        else [(root, plan, plan["tasks"])]
    )
    sources = {}
    for directory, manifest, subset in segments:
        jobs = directory / "jobs"
        attempts = validated_reports(jobs, manifest, tasks, 1)
        if "completed_prefixes" in manifest:
            # The runner exits nonzero on an agent timeout even if every slot
            # was measured. Never convert a timed-out task to a delivery.
            failed = any(
                row["status"] != "passed"
                for group in attempts.values()
                for row in group.values()
            )
            if read(directory / "exit.json") != {"runner_exit": int(failed)}:
                raise ValueError("runner status does not match the recorded attempts")
        for i, arm in enumerate(arms):
            checks = read(jobs / f"client-{i}/report.json")["validations"]
            if set(attempts[arm]) != {(t, 1) for t in subset} or not set(subset) <= {
                row["task"] for row in checks
            }:
                raise ValueError("incomplete or extra attempts or missing controls")
        for task in subset:
            sources[task] = directory, attempts
    review = ObservationReview(plan, tasks)
    trials = []
    totals = {arm: Counter() for arm in arms}
    paid = []
    seen = set()
    identities = set()
    versions = set()
    for entry in plan["order"]:
        task, rep, arm = entry
        peer = "orch" if arm == "baseline" else arm
        directory, attempts = sources[task]
        folder = attempt_dir(directory, plan, entry)
        result = attempts[arm][task, rep]
        obs = review.inspect(directory / "jobs", entry, result, paid)
        turns = len(result["turns"])
        if turns != 1 + int(tasks[task]["inspect_first"]):
            raise ValueError("unexpected interaction")
        usage = tally(folder / "meter", turns, plan["model"], seen)
        if usage["issues"]:
            raise ValueError("unreconciled usage")
        identity = read(folder / "meter/manifest.json")
        identity.pop("session")
        common = comparison_identity(
            arm, identity, {"requests_per_turn": plan["limits"][1]}
        )
        identities.add(json.dumps(common, sort_keys=True))
        versions.update(usage["versions"])
        rounds = []
        tools = Counter()
        pending = []
        receipts = []
        for n in range(1, turns + 1):
            meter = folder / f"meter/turn-{n}.jsonl"
            raw = calls_in_order(meter)
            actions = load(folder, peer, n)
            raw, unobserved = observed_requests(
                raw,
                actions,
                edit_navigation
                and result["status"] == "timeout"
                and result["turns"][n - 1]["timed_out"]
                and n == turns,
            )
            pending.extend(unobserved)
            batch = list(matched(raw, actions))
            rounds.extend(batch)
            tools.update(a.tool for a in actions)
            receipts.append(
                {
                    "meter": sha(meter),
                    "stdout": sha(folder / f"turn-{n}/stdout.txt"),
                    **(
                        {
                            "elapsed_ms": result["turns"][n - 1]["elapsed_ms"],
                            "requests": [
                                {
                                    "tool_bytes": row["tool_bytes"],
                                    "calls": row["calls"],
                                    "input": row["usage"]["input_tokens"],
                                    "cached": row["usage"]["input_tokens_details"][
                                        "cached_tokens"
                                    ],
                                }
                                for row in calls_in_order(meter)
                                if "reserved_usd" in row
                            ],
                        }
                        if edit_navigation
                        else {}
                    ),
                }
            )
        # Only the last turn can provide post-repair verification.
        checks = {} if pending else evidence(actions, raw, tasks[task]["checks"])
        counts = usage["observed"]
        metrics = {
            "eligible": int(obs["eligible_for_review"]),
            "target": checks.get("target", 0),
            "guard": checks.get("guard", 0),
            "requests": counts["requests"],
            "first_input": rounds[0][1]["usage"]["input_tokens"],
            "uncached": usage["uncached"],
            "output": counts["output"],
            "tools": sum(tools.values()),
            "batched_requests": sum(len(batch) > 1 for _, _, batch in rounds),
            "poll_only": sum(kind == "poll_only" for kind, _, _ in rounds),
            "usd": usage["usd"],
        }
        if edit_navigation:
            metrics["unobserved_proposals"] = len(pending)
            metrics["verified"] = int(obs["verified"])
            metrics["delivered"] = int(obs["delivered"])
            metrics.update(cache_breakdown(plan["model"], rounds[0][1], usage))
        totals[arm].update(metrics)
        trials.append(
            {
                **obs,
                **({"unobserved_at_timeout": pending} if pending else {}),
                "status": result["status"],
                "metrics": metrics,
                "calls": tools,
                "result": sha(folder / "result.json"),
                **({"turns": receipts} if edit_navigation else receipts[0]),
                **(
                    {"post_edit": navigation(batch)}
                    if edit_navigation and peer == "orch"
                    else {}
                ),
            }
        )
    cost = reconcile(ledger, paid, plan["usd_cap"])
    if (
        len(versions) != 1
        or len(identities) != 1
        or len(paid) > plan["max_requests"]
        or abs(sum(x["usd"] for x in totals.values()) - cost) > 1e-8
        or (
            not edit_navigation
            and not collect(jobs, catalog=CATALOG)["measurement_complete"]
        )
    ):
        raise ValueError("missing evidence or billing mismatch")
    return {
        "registration": registration,
        **({"supplement": SUPPLEMENT} if edit_navigation else {}),
        "scope": plan["scope"]
        if edit_navigation
        else "Separate two-task development diagnostic. Eligibility requires manual review of scope, commands and final claims. Both prompts identify eligible files.",
        "requests": len(paid),
        "estimated_usd": cost,
        "totals": totals,
        "trials": trials,
    }


if __name__ == "__main__":
    args = sys.argv[1:]
    edit = args[:1] == ["--edit-navigation"]
    paths = map(Path, args[1:] if edit else args)
    print(json.dumps(audit(*paths, edit_navigation=edit), indent=2))
