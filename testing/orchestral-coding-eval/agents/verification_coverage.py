"""Diagnose direct target and guard evidence in a registered repair rotation. No scoring."""

import argparse
from collections import Counter
from dataclasses import replace
from pathlib import Path

from a_receipts import read
from a_replacement import attempt_dir
from action_trace import direct_test, executions, load, passing_tests
from exercises import HERE, save, sha
from response_rounds import matched
from score import calls_in_order
from suite_visibility import earlier_passes
from verification_rounds import audit


def evidence(actions, calls, checks):
    packages = {x["package"] for x in checks}
    target = {v for x in checks for v in x["fail_to_pass"]}
    guard = {v for x in checks for v in x["pass_to_pass"]}
    if not target or not guard:
        raise ValueError("missing target or guard")
    last = audit(actions, calls, target, packages)["last_edit"]
    if last is None:
        return {"no_edit": 1}
    rounds = list(matched(calls, actions))
    cmds = executions(
        [
            replace(a, start=i, end=i)
            for i, (_, _, batch) in enumerate(rounds, 1)
            for a in batch
        ]
    )
    tests = [
        c
        for c in cmds
        if c.start > last
        and direct_test(c.command)
        and c.end is not None
        and c.complete_output
        and not c.interactive
    ]

    def after(step):
        return set().union(
            *(
                passing_tests(c.stdout)
                for c in tests
                if c.start > step and c.exit_code == 0 and not c.tool_error
            )
        )

    found = after(last)
    both = target | guard
    counts = {
        "edits": 1,
        "target": int(target <= found),
        "guard": int(guard <= found),
        "both": int(both <= found),
    }
    whole = {f"cargo test -p {p}" for p in packages}
    for c in tests:
        if (
            c.command not in whole
            or c.exit_code != 101
            or not any(
                "bind local HTTP fixture:" in line and "PermissionDenied" in line
                for line in c.stdout.splitlines()
            )
        ):
            continue
        later = after(c.end)
        counts.update(
            denied=1,
            prior_both=int(both <= earlier_passes(c.stdout)),
            later_both=int(both <= later),
            later_target=int(target <= later),
            later_requests=len(rounds) - c.end,
        )
        break
    return counts


def study(root, verify_repair):
    suite = HERE.parent
    if verify_repair:
        registered = suite / "reports/2026-12-24-verify-repair-plan.json"
        catalog = suite / "development/verify-repair.json"
        label = "Cross-module development repairs"
    else:
        registered = suite / "reports/2026-12-24-a-9fbdcf6-registered.json"
        catalog = suite / "tasks.json"
        label = "Last user turn of public A2"
    plan = read(registered)
    if read(root / "plan.json") != plan or sha(catalog) != plan["catalog"]:
        raise ValueError("different registered repair rotation")
    return plan, registered, catalog, label


def report(root, verify_repair=False):
    plan, registered, catalog, label = study(root, verify_repair)
    tasks = {t["id"]: t for t in read(catalog)["tasks"]}
    remaining = {
        (t, n, a) for t in plan["tasks"] for n in range(1, 6) for a in plan["clients"]
    }
    totals = {arm: Counter() for arm in plan["clients"]}
    rows = []
    for name, n, arm in plan["order"]:
        remaining.remove((name, n, arm))
        d = attempt_dir(root, plan, (name, n, arm))
        task = tasks[name]
        i = 1 + int(task.get("inspect_first", False))
        attempt = read(d / "result.json")
        if (attempt["task"], attempt["repetition"]) != (name, n) or len(
            attempt["turns"]
        ) != i:
            raise ValueError("mismatched attempt")
        file = d / f"meter/turn-{i}.jsonl"
        client = "orch" if arm == "baseline" else arm
        counts = evidence(load(d, client, i), calls_in_order(file), task["checks"])
        totals[arm].update(counts)
        rows.append([name, n, arm, sha(d / "result.json"), sha(file), counts])
    if remaining:
        raise ValueError("missing attempts")
    return {
        "scope": f"{label}. Named evidence in complete successful direct commands strictly after the last dedicated edit. Earlier passing suites in a failed command are diagnostic only. No answer or release credit.",
        "sources": {
            f.name: sha(f)
            for f in (
                Path(__file__),
                HERE / "action_trace.py",
                HERE / "suite_visibility.py",
                HERE / "verification_rounds.py",
                catalog,
                registered,
            )
        },
        "totals": totals,
        "fields": ["task", "repetition", "arm", "result", "meter", "counts"],
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--verify-repair", action="store_true")
    args = parser.parse_args()
    if args.output.exists():
        parser.error("use a new output")
    save(args.output, report(args.root, args.verify_repair))
