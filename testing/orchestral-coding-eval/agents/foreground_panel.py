"""Reconcile both registered foreground studies and pair costs and verification."""

import argparse
import os
from collections import Counter
from pathlib import Path

from a_campaign import FOREGROUND_ORIGINAL, HERE, REPEATS
from a_receipts import _collect, read
from a_replacement import attempt_dir
from action_trace import load
from exercises import save, sha
from paired_diagnostics import Task, analyze
from pending_panel import ARMS, measure
from response_rounds import matched
from score import calls_in_order

ROOT = HERE.parent
TRANSFER = "18153a5c9394d4ca70b11dca3c8d8d423a55dcb65c2dc936f7a26e2ef8bf3250"


def catalog_for(root, digest):
    # An isolated runner embeds its transfer catalog as tasks.json. Keep a
    # copy of the original next to it and always bind by registered content.
    for name in (
        "tasks.json",
        "tasks.original.json",
        "development/foreground-transfer.json",
    ):
        candidate = root / name
        if candidate.is_file() and sha(candidate) == digest:
            return candidate
    raise ValueError("missing registered foreground catalog")


def measurements(folder, arm, task, obs):
    client = "orch" if arm == "baseline" else arm
    result = read(folder / "result.json")
    turns = len(result["turns"])
    if not 1 <= turns <= 1 + int(task["inspect_first"]):
        raise ValueError("unexpected turn count")
    counts = Counter()
    for i in range(1, turns + 1):
        calls = calls_in_order(folder / f"meter/turn-{i}.jsonl")
        actions = load(folder, client, i)
        rounds = list(matched(calls, actions))
        counts.update(
            requests=len(rounds),
            poll_only=sum(label == "poll_only" for label, _, _ in rounds),
            tool_errors=sum(a.error is True for a in actions),
            sessions_requested=sum(
                a.tool == "exec_command" and "session" in a.args for a in actions
            ),
            early_returns=sum(
                a.tool == "exec_command"
                and isinstance(a.result, dict)
                and a.result.get("alive") is True
                for a in actions
            ),
        )
    # Only the final turn can contain a permitted edit and its verification.
    last = measure(obs, task["checks"], actions, calls)
    # The pending-exit study used this intersection as its primary measure.
    # This study uses cost per verified delivery, with coverage as a guard.
    last["eligible_with_target"] = last.pop("primary")
    return {**last, **counts}


def panel(root, ledger, part):
    prior = part == "prior"
    file = "coding" if prior else "transfer"
    registration = ROOT / f"reports/2026-12-24-foreground-{file}-registered.json"
    if sha(registration) != (FOREGROUND_ORIGINAL if prior else TRANSFER):
        raise ValueError("changed foreground registration")
    plan = read(registration)
    catalog = catalog_for(ROOT, plan["catalog"])
    receipt = _collect(root, registration, ledger, REPEATS, catalog=catalog)
    tasks = {t["id"]: t for t in read(catalog)["tasks"]}
    arms = receipt["mechanical"]["attempts"]
    if set(arms) != set(ARMS):
        raise ValueError("need four arms")
    observed = {
        (r["task"], r["repetition"], r["arm"]): r for r in receipt["observations"]
    }
    if len(observed) != len(plan["order"]) or len(observed) != receipt["recorded"]:
        raise ValueError("missing attempt")
    rows = []
    for arm, attempts in arms.items():
        for r in attempts:
            key = r["task"], r["repetition"], arm
            obs = observed.pop(key)
            if obs["eligible_for_review"] is not r["automated"]:
                raise ValueError("inconsistent automation outcome")
            folder = attempt_dir(root, plan, key)
            metrics = measurements(folder, arm, tasks[r["task"]], obs)
            rows.append(
                dict(
                    arm=arm,
                    part=part,
                    result=sha(folder / "result.json"),
                    metrics=metrics,
                    **r,
                )
            )
    if observed or sum(r["metrics"]["requests"] for r in rows) != receipt["requests"]:
        raise ValueError("unmatched requests")
    return rows, {
        "registration": sha(registration),
        "ledger": sha(ledger),
        "usd": receipt["estimated_usd"],
        "requests": receipt["requests"],
    }


def summary(rows, names, draws=10000):
    tasks = [
        Task(t, part, t, "orchestral", "local")
        for part, group in names.items()
        for t in group
    ]
    arms = {k: {} for k in ARMS}
    counts = {k: Counter() for k in ARMS}
    for r in rows:
        if r["part"] not in names:
            continue
        name = r["task"]
        key = (name, r["repetition"])
        arm = r["arm"]
        if name not in names[r["part"]] or key in arms[arm]:
            raise ValueError("unexpected task or duplicate repetition")
        arms[arm][key] = r
        counts[arm].update(r["metrics"])
    return {"counts": counts, **analyze(tasks, arms, seed=20261224, draws=draws)}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for arg in ("prior", "prior_ledger", "transfer", "transfer_ledger", "output"):
        ap.add_argument(arg, type=Path)
    args = ap.parse_args()
    os.umask(0o077)
    if args.output.exists() or args.prior_ledger.samefile(args.transfer_ledger):
        raise ValueError("require fresh output and separate ledgers")
    rows = []
    names = {}
    meta = {}
    for part in ("prior", "transfer"):
        root = getattr(args, part)
        records, meta[part] = panel(root, getattr(args, part + "_ledger"), part)
        rows.extend(records)
        names[part] = read(root / "plan.json")["tasks"]
    save(
        args.output,
        {
            "scope": "Development only. Automatic successes and checks pending review. Direct named tests require post-edit command success. Timing includes concurrent load and is observational.",
            "hashes": {
                f: sha(HERE / f)
                for f in (
                    "foreground_panel.py",
                    "pending_panel.py",
                    "paired_diagnostics.py",
                    "verification_rounds.py",
                    "a_receipts.py",
                    "score.py",
                    "action_trace.py",
                    "response_rounds.py",
                    "a_followthrough.py",
                )
            },
            "panels": meta,
            "observations": rows,
            "combined": summary(rows, names),
            "separate": {
                part: summary(rows, {part: group}) for part, group in names.items()
            },
        },
    )


if __name__ == "__main__":
    main()
