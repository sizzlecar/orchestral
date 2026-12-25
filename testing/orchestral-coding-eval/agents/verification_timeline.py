"""Split the final user turn at matched edit, named checks and reply boundaries."""

import json
import sys
from collections import Counter, defaultdict
from dataclasses import replace
from pathlib import Path

from action_trace import direct_test, executions, load
from exercises import sha
from foreground_visibility import ROOT, cases
from response_rounds import matched
from score import calls_in_order
from verification_rounds import audit

CLIENTS = ("orch", "pi", "opencode")


def measure(records, actions, checks):
    target = {t for c in checks for t in c["fail_to_pass"]}
    guard = {t for c in checks for t in c["pass_to_pass"]}
    if not target or not guard:
        raise ValueError("missing target or guard")
    packages = {c["package"] for c in checks}
    info = audit(actions, records, target | guard, packages)
    rounds = list(matched(records, actions))
    last, proof = info["last_edit"], info["target_at"]
    if (
        not proof
        or proof >= len(rounds)
        or not rounds[-1][1]["delivered"]
        or rounds[-1][2]
    ):
        return None

    times = [r["timing_ns"] for _, r, _ in rounds]
    previous = 0
    # Streaming can finish a tool call before the previous HTTP body drains.
    for t in times:
        if not previous <= t["upstream"] <= t["eof"]:
            raise ValueError("reversed meter timestamps")
        previous = t["upstream"]

    # The next request starts only after the whole tool batch returns.
    start = times[0]["upstream"]
    edited = times[last - 1]["eof"]
    observed = times[proof]["upstream"]
    reply = times[-1]["upstream"]
    if not start <= edited <= observed <= reply:
        raise ValueError("reversed phase boundaries")
    commands = executions(
        [
            replace(a, start=i, end=i)
            for i, (_, _, batch) in enumerate(rounds, 1)
            for a in batch
        ]
    )
    tests = [c for c in commands if last < c.start <= proof and direct_test(c.command)]
    whole = {f"cargo test -p {pkg}" for pkg in packages}
    full = [c for c in tests if c.command.strip() in whole]
    return {
        "through_edit_ns": edited - start,
        "to_checks_ns": observed - edited,
        "after_checks_ns": reply - observed,
        "reply_ns": times[-1]["eof"] - reply,
        "test_commands": len(tests),
        "package_commands": len(full),
        "package_nonzero": sum(
            c.end is not None and c.end <= proof and c.exit_code not in (None, 0)
            for c in full
        ),
        "extra_requests": len(rounds) - proof - 1,
        "immediate_reply": int(proof + 1 == len(rounds)),
    }


def summarize(panel):
    totals = {arm: Counter() for arm in CLIENTS}
    selected = Counter()
    tasks = defaultdict(lambda: Counter())
    strata = defaultdict(Counter)
    for (_, task, _), group in panel.items():
        if set(group) != set(CLIENTS):
            raise ValueError("incomplete client group")
        selected.update(arm for arm, row in group.items() if row is not None)
        if None in group.values():
            continue
        tasks[task]["groups"] += 1
        subset = strata[
            "any_package_nonzero"
            if any(row["package_nonzero"] for row in group.values())
            else "no_observed_package_nonzero"
        ]
        subset["groups"] += 1
        for arm, row in group.items():
            totals[arm].update(row)
            subset[arm + "_to_checks_ns"] += row["to_checks_ns"]
            tasks[task][arm + "_to_checks_ns"] += row["to_checks_ns"]
    return {
        "groups": len(panel),
        "eligible": selected,
        "matched": sum(t["groups"] for t in tasks.values()),
        "matched_totals": totals,
        "matched_by_task": tasks,
        "by_package_outcome": strata,
    }


def replay(prior, recovery, transfer):
    receipt = ROOT / "reports/2026-12-24-foreground-nine.json"
    panel = defaultdict(dict)
    for key, folder, row, checks, turn in cases(prior, recovery, transfer, receipt):
        arm = key[-1]
        if arm not in CLIENTS:
            continue
        if arm in panel[key[:-1]]:
            raise ValueError("duplicate observation")
        raw = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
        actions = load(folder, arm, turn)
        panel[key[:-1]][arm] = (
            measure(raw, actions, checks) if row["automated"] else None
        )
    return {
        "receipt": sha(receipt),
        "scope": "Last user turn. Automated pass, delivered reply, named target and guard passes in complete successful direct commands initiated strictly after the last native edit batch. Includes archived outputs, not necessarily visible in the prompt. No inference of shell edits. Times cover first upstream dispatch through last response EOF, split at edit response EOF, first post-check request and final reply request. Intervals include sibling operations. Test counts use launches after edit through check batch.",
        **summarize(panel),
    }


if __name__ == "__main__":
    print(json.dumps(replay(*map(Path, sys.argv[1:])), indent=2, sort_keys=True))
