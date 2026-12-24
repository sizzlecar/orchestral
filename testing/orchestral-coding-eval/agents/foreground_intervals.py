"""Attribute elapsed time on a whole-task prefix of the foreground development panel."""

import argparse
from collections import Counter
from pathlib import Path

from a_campaign import FOREGROUND_ORIGINAL, REPEATS, rotation
from a_receipts import read, validate_checks
from a_replacement import attempt_dir
from action_trace import (
    direct_test,
    executions,
    load,
    passing_tests,
    verification_evidence,
)
from exercises import save, sha
from foreground_panel import ROOT, catalog_for, panel, summary
from interrupted_rotation import audit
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


def turn_metrics(turns, *, union=False):
    """Never charge the handoff between user turns as a tool wait."""
    result = Counter()
    for rounds in turns:
        result.update(intervals(rounds, union=union))
    return result


def shared_checks(attempts):
    """Describe visible tests separately from checks injected by the verifier."""
    shared = None
    rows = []
    for rep, arm, actions in attempts:
        names = set()
        for cmd in executions(actions):
            if (
                direct_test(cmd.command)
                and cmd.end is not None
                and cmd.exit_code == 0
                and cmd.complete_output
                and not cmd.interactive
                and not cmd.tool_error
            ):
                names.update(passing_tests(cmd.stdout))
        shared = names if shared is None else shared & names
        rows.append({"rep": rep, "arm": arm, "successful_names": len(names)})
    if shared is None:
        raise ValueError("missing repair attempts")
    for row, (_, _, actions) in zip(rows, attempts, strict=True):
        row["after_last_edit"] = verification_evidence(actions, shared)[
            "direct_target_count"
        ]
    return {"intersection": sorted(shared), "attempts": rows}


def inspect(root, count, *, union=False, ledger=None, interrupted=False):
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
    repairs = {}
    order = plan["order"][: count * REPEATS * len(arms)]
    if interrupted:
        if count != len(plan["tasks"]) or ledger is None:
            raise ValueError("interruption audit needs the full plan and ledger")
        partial = audit(root, ledger, "foreground-coding")
        order = order[: -len(partial["recovery_order"])]
    for name, rep, arm in order:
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
        turns = result["turns"]
        expected = 1 + int(task["inspect_first"])
        if not 1 <= len(turns) <= expected:
            raise ValueError("unexpected turn count")
        delivered = len(turns) == expected
        history = []
        for i, turn in enumerate(turns, 1):
            log = folder / f"turn-{i}"
            digest = sha(log / "prompt.txt")
            if digest != prompts.setdefault((name, i), digest):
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
            if (
                i < expected
                and changes
                and (not result["violations"] or len(turns) > i)
            ):
                raise ValueError("continued after inspection write")
            actions = load(folder, client, i)
            rounds = list(matched(calls, actions))
            for _, call, _ in rounds:
                key = call["response_id"]
                if not key or key in ids:
                    raise ValueError("missing or duplicate response")
                ids.add(key)
            history.append(rounds)
            delivered &= turn_delivered(client, turn, calls, log, plan["limits"][0])
        metrics = turn_metrics(history, union=union)
        metrics["elapsed_ms"] = sum(t["elapsed_ms"] for t in turns)
        metrics["delivered"] = delivered
        if task["inspect_first"]:
            repairs.setdefault(name, []).append(
                (rep, arm, actions if len(turns) == expected else [])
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
            metrics[group] = (
                len(turns) == expected
                and verification_evidence(actions, names)["direct_target_pass"]
            )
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
    report = {
        "time_accounting": "meter interval union, report overlaps separately"
        if union
        else "strict non-overlap",
        "scope": "Development prefix only, before ledger reconciliation and content review. Test gaps include all work in a batch containing cargo test. Later polls are separate. No causal or release verdict.",
        "registration": sha(registration),
        "driver": sha(Path(__file__)),
        "rows": rows,
        "totals": totals,
    }

    if interrupted:
        report.update(
            scope="Interrupted development study. All intact four-client blocks only. No overall score. Timings sum turns. Excluded attempts and open reservations appear in the stop receipt.",
            receipt=partial,
            shared_repair_turn_checks={k: shared_checks(v) for k, v in repairs.items()},
        )
    elif ledger is not None:
        if count != len(plan["tasks"]):
            raise ValueError("reconcile only a full rotation")
        records, meta = panel(root, ledger, "prior")
        reconcile(rows, records)
        report.update(
            scope="First development rotation only. Ledger reconciled. User turns timed separately. Direct checks use only the repair turn. Transfer and content review pending.",
            receipt=meta,
            shared_repair_turn_checks={k: shared_checks(v) for k, v in repairs.items()},
            paired=summary(records, {"prior": plan["tasks"]}),
        )
    return report


def reconcile(rows, records):
    indexed = {(r["task"], r["rep"], r["arm"]): r for r in rows}
    if len(indexed) != len(rows):
        raise ValueError("duplicate interval record")
    for r in records:
        row = indexed.pop((r["task"], r["repetition"], r["arm"]), None)
        if row is None or row["result"] != r["result"]:
            raise ValueError("unmatched receipt")
        m = row["metrics"]
        if (
            m["elapsed_ms"] != r["ms"]
            or abs(m["usd"] - r["usage"]["usd"]) > 1e-9
            or m["poll_requests"] != r["metrics"]["poll_only"]
            or any(
                m[k] != r["metrics"][k]
                for k in ("eligible", "verified", "delivered", "requests")
            )
        ):
            raise ValueError("intervals disagree with receipt")
    if indexed:
        raise ValueError("missing receipt")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("count", type=int)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--union", action="store_true", help="diagnose overlapping meter intervals"
    )
    parser.add_argument("--ledger", type=Path)
    parser.add_argument("--interrupted", action="store_true")
    args = parser.parse_args()
    if args.output.exists():
        parser.error("require a fresh output")
    save(
        args.output,
        inspect(
            args.root,
            args.count,
            union=args.union,
            ledger=args.ledger,
            interrupted=args.interrupted,
        ),
    )
