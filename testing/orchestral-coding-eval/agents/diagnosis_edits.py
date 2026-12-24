"""Partition D10 model requests using executed actions between successful edits."""

import argparse
import json
from collections import Counter
from pathlib import Path

from action_trace import EDITS, direct_test, load
from exercise_receipts import read
from exercises import HERE, save, sha
from response_rounds import matched
from score import calls_in_order


def partition(rounds, steps):
    successes = [
        i
        for i, (_, _, batch) in enumerate(rounds, 1)
        if any(a.tool in EDITS and a.error is False for a in batch)
    ]
    if not successes or successes != steps:
        raise ValueError("different edit boundary")
    kinds = Counter()
    flags = Counter()
    prior_failed = set()
    pending = False
    for i, (phase, _, batch) in enumerate(rounds, 1):
        edits = [a for a in batch if a.tool in EDITS]
        if any(type(a.error) is not bool for a in edits):
            raise ValueError("unknown edit status")
        failed = [a for a in edits if a.error]
        ok = len(edits) > len(failed)
        tested = any(
            a.tool in ("bash", "exec_command")
            and direct_test(a.args.get("cmd", a.args.get("command")))
            for a in batch
        )

        def key(a):
            return a.tool, json.dumps(a.args, sort_keys=True)

        if steps[0] < i <= steps[-1]:
            if edits:
                kind = (
                    "mixed_edit"
                    if failed and ok
                    else "failed_edit"
                    if failed
                    else "successful_edit"
                )
                if pending:
                    flags["next_edit_after_failure"] += 1
                    flags["next_edit_succeeded"] += int(ok and not failed)
                flags["identical_failed_action_repeated"] += int(
                    any(key(a) in prior_failed for a in edits)
                )
                flags["edit_also_testing"] += int(tested)
            elif tested:
                kind = "direct_cargo_test"
            elif phase == "poll_only":
                kind = "poll"
            else:
                kind = "other"
            kinds[kind] += 1
        if edits:
            pending = bool(failed)
            prior_failed = {key(a) for a in failed}
    if sum(kinds.values()) != steps[-1] - steps[0]:
        raise ValueError("unassigned step")
    return kinds, flags


def analyze(root):
    timeline = HERE.parent / "reports/2026-12-24-d-diagnosis-timeline.json"
    records = read(timeline)
    for f in ("action_trace.py", "response_rounds.py"):
        if sha(HERE / f) != records["sources"][f]:
            raise ValueError("changed action decoder")
    expected = {(n, a) for n in range(1, 6) for a in ("orch", "pi", "opencode")}
    rows = []
    totals = {}
    for row in records["rows"]:
        name, n, a = row["order"]
        if name != "D10":
            continue
        expected.remove((n, a))
        folder = (root / f"{name}-{n}-{a}").resolve(strict=True)
        meter = folder / "meter/turn-1.jsonl"
        if (
            row["result"] != sha(folder / "result.json")
            or row["meter"] != sha(meter)
            or row["native_output"] != sha(folder / "turn-1/stdout.txt")
            or not row["delivered"]
            or row["unexecuted_proposals"]
        ):
            raise ValueError("incomplete action history")
        rounds = list(matched(calls_in_order(meter), load(folder, a, 1)))
        steps = row["edit_steps"]
        kinds, flags = partition(rounds, steps)
        metrics = dict(
            through_first=steps[0],
            between=sum(kinds.values()),
            after_last=len(rounds) - steps[-1],
            requests=len(rounds),
            **kinds,
            **flags,
        )
        totals.setdefault(a, Counter()).update(metrics)
        rows.append({"order": row["order"], "metrics": metrics})
    if expected:
        raise ValueError("missing trial")
    return {
        "scope": "D10 batches after the first through the last successful dedicated edit, including test edits. Next edit after an error is a sequence marker, not proof of intent. Direct cargo test requests exclude compound shell commands except chains of tests. No score.",
        "timeline": sha(timeline),
        "driver": sha(Path(__file__)),
        "totals": totals,
        "rows": rows,
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("root", type=Path)
    ap.add_argument("output", type=Path)
    opts = ap.parse_args()
    if opts.output.exists():
        ap.error("fresh output required")
    save(opts.output, analyze(opts.root))
