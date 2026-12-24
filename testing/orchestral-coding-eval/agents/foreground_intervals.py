"""Attribute elapsed time on a whole-task prefix of the foreground development panel."""

import argparse
from collections import Counter
from pathlib import Path

from a_campaign import FOREGROUND_ORIGINAL, REPEATS, rotation
from a_receipts import read, validate_checks
from a_replacement import attempt_dir
from action_trace import load, verification_evidence
from exercises import save, sha
from foreground_panel import ROOT, catalog_for
from response_rounds import matched
from score import calls_in_order, check_turn, quantile, turn_delivered
from workspace_trace import events


def intervals(rounds, *, union=False):
    """Charge a gap once to the preceding batch, even with several commands."""
    counts = Counter()
    previous = None
    for label, row, batch in rounds:
        timing = row["timing_ns"]
        start, end = timing["received"], timing["finished"]
        if not 0 <= start <= end:
            raise ValueError("invalid request time")
        if previous:
            prior, prior_start, last = previous
            if start < prior_start:
                raise ValueError("out-of-order request starts")
            if start < last:
                if not union:
                    raise ValueError("overlapping requests")
                # Streaming clients may continue before the meter drains EOF.
                # Count every request and charge, but only new wall time.
                counts["overlapping_requests"] += 1
                counts["overlap_ns"] += min(end, last) - start
            else:
                counts[prior + "_ns"] += start - last
        covered = previous[2] if previous else start
        counts["meter_ns"] += max(0, end - max(covered, start))
        counts["requests"] += 1
        counts["usd"] += row["estimated_usd"]
        commands = [
            a.args.get("cmd", a.args.get("command", ""))
            for a in batch
            if a.tool in ("bash", "exec_command")
        ]
        if label == "poll_only":
            kind = "poll"
        elif any("cargo test" in cmd for cmd in commands):
            kind = "test"
        else:
            kind = "other"
        counts[kind + "_requests"] += 1
        previous = kind, start, max(covered, end)
    return counts


def inspect(root, count, *, union=False):
    registration = ROOT / "reports/2026-12-24-foreground-coding-registered.json"
    plan = read(registration)
    arms = list(plan["clients"])
    if (
        sha(registration) != FOREGROUND_ORIGINAL
        or read(root / "plan.json") != plan
        or plan["order"] != list(rotation(plan["tasks"], arms))
        or not 1 <= count <= len(plan["tasks"])
    ):
        raise ValueError("expected a whole-task prefix of the registered rotation")
    catalog = catalog_for(ROOT, plan["catalog"])
    tasks = {t["id"]: t for t in read(catalog)["tasks"]}
    rows = []
    ids = set()
    sessions = set()
    prompts = {}
    for name, rep, arm in plan["order"][: count * REPEATS * len(arms)]:
        folder = attempt_dir(root, plan, (name, rep, arm))
        state = folder / "meter"
        client = "orch" if arm == "baseline" else arm
        task = tasks[name]
        result = read(folder / "result.json")
        manifest = read(state / "manifest.json")
        if (
            (result["task"], result["repetition"]) != (name, rep)
            or manifest["binary"] != plan["clients"][arm]
            or manifest["client"] != client
            or manifest["model"] != plan["model"]
            or manifest["reasoning"] != plan["effort"]
            or manifest["sources"] != plan["native"]
            or not manifest["session"]
            or manifest["session"] in sessions
        ):
            raise ValueError("invalid attempt identity")
        sessions.add(manifest["session"])
        # This timing diagnostic is restricted to single-turn tasks.
        if task["inspect_first"] or len(result["turns"]) != 1:
            raise ValueError("expected one turn")
        log = folder / "turn-1"
        digest = sha(log / "prompt.txt")
        if digest != prompts.setdefault(name, digest):
            raise ValueError("different prompts")
        calls = calls_in_order(state / "turn-1.jsonl")
        check_turn(
            read(state / "turn-1.cleanup"),
            calls,
            events(state, 1),
            plan["limits"],
            plan["model"],
        )
        actions = load(folder, client, 1)
        rounds = list(matched(calls, actions))
        for _, call, _ in rounds:
            key = call["response_id"]
            if not key or key in ids:
                raise ValueError("missing or duplicate response")
            ids.add(key)
        metrics = intervals(rounds, union=union)
        turn = result["turns"][0]
        metrics["elapsed_ms"] = turn["elapsed_ms"]
        metrics["delivered"] = turn_delivered(
            client, turn, calls, log, plan["limits"][0]
        )
        patch = result["verification"]
        metrics["verified"] = bool(
            patch and validate_checks(task, patch, folder / "verification")
        )
        metrics["eligible"] = bool(
            metrics["verified"]
            and metrics["delivered"]
            and not result["violations"]
            and result["status"] == "passed"
        )
        for group in ("fail_to_pass", "pass_to_pass"):
            names = {test for check in task["checks"] for test in check[group]}
            metrics[group] = verification_evidence(actions, names)["direct_target_pass"]
        rows.append(
            {
                "task": name,
                "rep": rep,
                "arm": arm,
                "result": sha(folder / "result.json"),
                "metrics": metrics,
            }
        )
    totals = {}
    for arm in arms:
        series = [r["metrics"] for r in rows if r["arm"] == arm]
        totals[arm] = Counter()
        for obs in series:
            totals[arm].update(obs)
        totals[arm]["p50_ms"] = quantile([m["elapsed_ms"] for m in series], 0.5)
    return {
        "time_accounting": "meter interval union, report overlaps separately"
        if union
        else "strict non-overlap",
        "scope": "Development prefix only, before ledger reconciliation and content review. Test gaps include all work in a batch containing cargo test. Later polls are separate. No causal or release verdict.",
        "registration": sha(registration),
        "driver": sha(Path(__file__)),
        "rows": rows,
        "totals": totals,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("count", type=int)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--union", action="store_true", help="diagnose overlapping meter intervals"
    )
    args = parser.parse_args()
    if args.output.exists():
        parser.error("require a fresh output")
    save(args.output, inspect(args.root, args.count, union=args.union))
