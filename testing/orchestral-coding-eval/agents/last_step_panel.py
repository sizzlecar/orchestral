"""Reconcile registered output-limit studies, separating proposals from execution."""

import argparse
import os
from pathlib import Path

from a_campaign import (
    CATALOG,
    LAST_STEP_CATALOG,
    LAST_STEP_TASKS,
    SILENT_CATALOG,
    SILENT_TASKS,
)
from a_receipts import collect, read
from a_replacement import attempt_dir
from action_trace import load
from exercises import HERE, save, sha
from paired_diagnostics import DRAWS, SEED, repair
from pending_panel import ARMS, measure, summarize
from score import calls_in_order

REGISTRATION = (
    Path(__file__).resolve().parents[1] / "reports/2026-12-23-last-step-registered.json"
)
SILENT_REGISTRATION = REGISTRATION.with_name("2026-12-24-silent-output-registered.json")
EXHAUSTED = "Error: Agent Run incomplete: LimitReached { limit: ModelSteps }"


def metrics(obs, checks, actions, records, limit, process, error_lines, empty_stdout):
    paid = [r for r in records if "reserved_usd" in r]
    capped = any(r.get("rejected") == "request cap" for r in records)
    exhausted = obs["arm"] in ("baseline", "orch") and EXHAUSTED in error_lines
    if not paid or len(paid) > limit or capped != obs["request_cap_denial"]:
        raise ValueError("meter and observation disagree")
    last = paid[-1]
    if exhausted and (
        obs["delivered"]
        or obs["eligible_for_review"]
        or capped
        or len(paid) != limit
        or process["exit_code"] != 1
        or process["timed_out"]
        or process["output_limit"]
        or not empty_stdout
        or last["status"] != "completed"
        or not last["calls"]
        or last["delivered"]
        or len(paid) != len(records)
    ):
        raise ValueError("inconsistent decision limit evidence")
    # The runtime rejects the final proposed batch before dispatch. Match all
    # earlier calls and fail closed if an exchange for that proposal exists.
    paired = records[:-1] if exhausted else records
    data = measure(obs, checks, actions, paired)
    if data["requests"] + int(exhausted) != len(paid):
        raise ValueError("unmatched requests")
    return {
        **data,
        "requests": len(paid),
        "primary": data["eligible"],
        "eligible_with_target": data["primary"],
        "verified_without_delivery": obs["verified"] and not obs["delivered"],
        "reached_ceiling": len(paid) == limit,
        "tools_at_ceiling": len(paid) == limit and bool(last["calls"]),
        "rejected_by_meter": capped,
        "model_steps_exhausted": exhausted,
        "unexecuted_last_proposals": len(last["calls"]) if exhausted else 0,
    }


def silent_limits(records, limit):
    """Detect the measured symptom without inferring what a model intended."""
    paid = [r for r in records if "reserved_usd" in r]
    prior_actions = False
    unknown = 0
    events = []
    for index, row in enumerate(paid):
        if prior_actions and row.get("status") == "incomplete" and not row["calls"]:
            usage = row.get("usage") or {}
            output = usage.get("output_tokens")
            details = usage.get("output_tokens_details") or {}
            reasoning = details.get("reasoning_tokens")
            if type(output) is not int or type(reasoning) is not int:
                unknown += 1
            elif not 0 <= reasoning <= output:
                raise ValueError("inconsistent reasoning usage")
            elif output == reasoning and output > 0:
                following = paid[index + 1 :]
                events.append(
                    {
                        "request": index + 1,
                        "output": output,
                        "at_output_cap": output == limit,
                        "subsequent_requests": len(following),
                        "next_proposals": following[0]["calls"] if following else None,
                    }
                )
        prior_actions |= bool(row["calls"])
    return {
        "events": events,
        "unknown_breakdown": unknown,
    }


def analyze(root, registration, ledger):
    plan = read(registration)
    silent = plan["catalog"] == SILENT_CATALOG
    pinned, catalog, names = (
        (SILENT_REGISTRATION, SILENT_CATALOG, SILENT_TASKS)
        if silent
        else (REGISTRATION, LAST_STEP_CATALOG, LAST_STEP_TASKS)
    )
    if (
        sha(registration) != sha(pinned)
        or sha(CATALOG) != catalog
        or plan["tasks"] != list(names)
        or plan["original"] != plan["tasks"][:1]
        or plan["transfer"] != plan["tasks"][1:]
        or list(plan["clients"]) != list(ARMS)
        or plan["bootstrap"] != {"unit": "task", "draws": DRAWS, "seed": SEED}
    ):
        raise ValueError("use the isolated study harness and frozen registration")
    receipt = collect(root, registration, ledger)
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"]}
    rows = []
    for obs in receipt["observations"]:
        identity = {k: obs[k] for k in ("task", "repetition", "arm")}
        folder = attempt_dir(root, plan, (obs["task"], obs["repetition"], obs["arm"]))
        task = tasks[obs["task"]]
        result = folder / "result.json"
        (process,) = read(result)["turns"]
        client = "orch" if obs["arm"] == "baseline" else obs["arm"]
        logs = folder / "turn-1"
        err = logs / "stderr.txt"
        meter = folder / "meter/turn-1.jsonl"
        records = calls_in_order(meter)
        data = metrics(
            obs,
            task["checks"],
            load(folder, client, 1),
            records,
            plan["limits"][1],
            process,
            err.read_text().splitlines(),
            (logs / "stdout.txt").stat().st_size == 0,
        )
        if silent:
            evidence = silent_limits(records, plan["limits"][2])
            identity.update(meter=sha(meter), silent_limits=evidence)
            data.update(
                silent_attempt=int(bool(evidence["events"])),
                silent_unknown=evidence["unknown_breakdown"],
            )
        rows.append(
            {**identity, "metrics": data, "result": sha(result), "stderr": sha(err)}
        )
    if sum(r["metrics"]["requests"] for r in rows) != receipt["requests"]:
        raise ValueError("missing charged calls")
    return {
        "scope": "Mechanical delivery and independent verification only. Review final claims and constraints separately. Single-task intervals are degenerate. No release verdict.",
        "registration": receipt["registration"],
        "collector": sha(Path(__file__)),
        "sources": {
            name: sha(HERE / name)
            for name in (
                "pending_panel.py",
                "a_receipts.py",
                "verification_rounds.py",
                "a_followthrough.py",
                "action_trace.py",
                "response_rounds.py",
                "paired_diagnostics.py",
                "score.py",
            )
        },
        "requests": receipt["requests"],
        "estimated_usd": receipt["estimated_usd"],
        "bootstrap": plan["bootstrap"],
        "panels": {
            k: summarize(rows, plan[k]) for k in ("tasks", "original", "transfer")
        },
        "mechanical": repair(receipt),
        "observations": rows,
    }


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "ledger", "output"):
        cli.add_argument(name, type=Path)
    args = cli.parse_args()
    if args.output.exists():
        cli.error("fresh output required")
    save(args.output, analyze(args.root, args.registration, args.ledger))
