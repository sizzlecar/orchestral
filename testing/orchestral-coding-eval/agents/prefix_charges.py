"""Attribute matched request costs for complete tasks strictly before an incident."""

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path

from a_receipts import read, validate_checks
from a_replacement import attempt_dir
from a_request_mix import partition
from action_trace import load
from exercises import HERE, sha
from response_rounds import matched
from score import calls_in_order, tally


def profile(root, registered, closure):
    plan = read(registered)
    if sha(registered) != closure["registration"] or read(root / "plan.json") != plan:
        raise ValueError("unexpected registration")
    catalog = HERE.parent / "tasks.json"
    if sha(catalog) != plan["catalog"]:
        raise ValueError("unexpected tasks")
    tasks = {t["id"]: t for t in read(catalog)["tasks"]}
    n = closure["original_stop"]["completed"]
    if plan["order"][n][:2] != closure["position"]:
        raise ValueError("unexpected stop position")
    limit = n - n % (5 * len(plan["clients"]))
    arms = {}
    seen = set()
    for arm in ("orch", "pi"):
        phases, inputs = defaultdict(Counter), defaultdict(Counter)
        counts = Counter()
        bad = set()
        for entry in plan["order"][:limit]:
            if entry[2] != arm:
                continue
            folder = attempt_dir(root, plan, entry)
            result = read(folder / "result.json")
            usage = tally(folder / "meter", len(result["turns"]), plan["model"], seen)
            if usage["issues"] or [result["task"], result["repetition"]] != entry[:2]:
                raise ValueError("unmeasured or mismatched sample")
            patch = result["verification"]
            verified = bool(
                patch
                and validate_checks(tasks[entry[0]], patch, folder / "verification")
            )
            counts.update(
                attempts=1,
                automated=int(
                    verified
                    and result["status"] == "passed"
                    and not result["violations"]
                ),
                requests=usage["observed"]["requests"],
                usd=usage["usd"],
            )
            for turn in range(1, len(result["turns"]) + 1):
                logs = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
                actions = load(folder, arm, turn, expand_artifacts=False)
                by_phase, by_input = partition(logs, actions, plan["model"])
                for k, v in by_phase.items():
                    phases[k].update(v)
                for k, v in by_input.items():
                    inputs[k].update(v)
                for i, (_, _, batch) in enumerate(matched(logs, actions)):
                    for a in batch:
                        if a.tool != "exec_command" or not a.error:
                            continue
                        if (
                            a.result.get("code")
                            in ("exec_workdir_invalid", "exec_host_execution_denied")
                            and "workdir" in a.args
                        ):
                            counts.update(
                                directory_rejections=1, initial_rejections=int(i == 0)
                            )
                            bad.add(tuple(entry))
        if (
            sum(v["requests"] for v in phases.values()) != counts["requests"]
            or abs(sum(v["usd"] for v in phases.values()) - counts["usd"]) > 1e-9
        ):
            raise ValueError("phase totals differ from ledger")
        counts["usd"] = round(counts["usd"], 10)
        for v in phases.values():
            v["usd"] = round(v["usd"], 10)
        arms[arm] = {
            "observations": counts,
            "by_proposal": phases,
            "uncached_after": inputs,
        }
        if arm == "orch":
            arms[arm]["affected_attempts"] = len(bad)
    return {
        "scope": "Diagnostic only. Proposals classify requests, not effects or achievable savings. Final messages and independent validation still need review.",
        "registration": sha(registered),
        "tasks": plan["tasks"][: limit // (5 * len(plan["clients"]))],
        "arms": arms,
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    for k in ("root", "registered", "closure"):
        ap.add_argument(k, type=Path)
    args = ap.parse_args()
    print(json.dumps(profile(args.root, args.registered, read(args.closure)), indent=2))
