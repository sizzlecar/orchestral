"""Check how A runs followed up earlier process observations. Never run their commands."""

import argparse
import os
from collections import Counter
from pathlib import Path

import a_panel
from a_receipts import read
from a_replacement import attempt_dir
from action_trace import EDITS, direct_test, executions, load, passing_tests
from exercises import HERE, save, sha
from response_rounds import matched
from score import calls_in_order
from verification_rounds import audit


def command_counts(actions, targets, packages):
    counts = Counter()
    complete_tests = set()
    first_failure_end = None
    commands = executions(actions)
    for command in commands:
        if command.exit_code is None:
            counts["unknown_exit"] += 1
            if direct_test(command.command):
                counts["unknown_test_exit"] += 1
                named = passing_tests(command.stdout)
                if named:
                    counts["named_pass_before_unknown_exit"] += 1
                    if targets and targets <= named:
                        counts["target_before_unknown_exit"] += 1
        if direct_test(command.command):
            if first_failure_end is not None and first_failure_end < command.start:
                counts["later_test_launch"] += 1
            if command.command in {
                f"cargo test -p {pkg}" for pkg in packages
            } and command.exit_code not in (0, None):
                if first_failure_end is None:
                    first_failure_end = command.end
                counts["whole_package_failed"] += 1
            if (
                command.exit_code == 0
                and not command.tool_error
                and command.complete_output
            ):
                complete_tests.update(passing_tests(command.stdout))
    for kind, check in (
        ("format", "cargo fmt --all -- --check"),
        ("diff", "git diff --check"),
    ):
        previous = None
        for command in commands:
            if check not in [part.strip() for part in command.command.split("&&")]:
                continue
            if previous is not None and previous.end < command.start:
                counts["repeated_" + kind] += 1
                if any(
                    a.tool in EDITS and previous.start < a.start < command.start
                    for a in actions
                ):
                    counts["intervening_edit_" + kind] += 1
            if (
                command.exit_code == 0
                and command.end is not None
                and not command.tool_error
            ):
                previous = command
    counts["any_successful_named_target"] = int(
        bool(targets) and targets <= complete_tests
    )
    return counts


def analyze(opts):
    panel = read(opts.panel)
    opts.private_review = None
    if a_panel.collect(opts) != {
        k: v for k, v in panel.items() if k != "verification_evidence"
    }:
        raise ValueError("unmatched A report")
    specs = {t["id"]: t for t in read(HERE.parent / "tasks.json")["tasks"]}
    plan = read(opts.original)
    isolated = read(opts.receipt)["isolated"]
    summary = {arm: Counter() for arm in plan["clients"]}
    cases = {arm: [] for arm in plan["clients"]}
    for obs in read(opts.output / "reconciled.json")["observations"]:
        case, rep, arm = obs["task"], obs["repetition"], obs["arm"]
        if obs.get("replacement"):
            folder = attempt_dir(opts.output, isolated, (case, 1, arm))
        else:
            folder = attempt_dir(opts.root, plan, (case, rep, arm))
        checks = specs[case]["checks"]
        targets = {t for c in checks for t in c["fail_to_pass"]}
        packages = {c["package"] for c in checks}
        turn = 1 + int(specs[case].get("inspect_first", False))
        if len(read(folder / "result.json")["turns"]) != turn:
            raise ValueError("incomplete last turn")
        actions = load(folder, arm, turn)
        records = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
        timing = audit(actions, records, targets, packages)
        counts = command_counts(actions, targets, packages)
        total = summary[arm]
        total.update(
            attempts=1,
            eligible=int(obs["eligible_for_review"]),
            poll_only=timing["poll_only"],
            requests=timing["requests"],
            target_after_edit=int(timing["target_at"] is not None),
            whole_package_first=int(timing["whole_package_first"]),
            whole_package_nonzero_first=int(timing["whole_package_nonzero_first"]),
        )
        total["poll_only_usd"] += sum(
            row["estimated_usd"]
            for group, row, _ in matched(records, actions)
            if group == "poll_only"
        )
        for key, value in counts.items():
            total[key] += value
            total[key + "_attempts"] += int(value > 0)
        if counts["unknown_exit"] or not obs["eligible_for_review"]:
            cases[arm].append(
                {
                    "task": case,
                    "rep": rep,
                    "eligible": obs["eligible_for_review"],
                    "independent_pass": obs["verified"],
                    **timing,
                    **counts,
                }
            )
    for arm, stats in summary.items():
        expected = panel["verification_evidence"]["arms"][arm]
        if (
            stats["attempts"] != expected["recorded"]
            or stats["eligible"] != expected["eligible"]
            or stats["unknown_exit"] != expected["open_commands"]
        ):
            raise ValueError("inconsistent final-turn evidence")
        stats["poll_only_usd"] = round(stats["poll_only_usd"], 10)
    return {
        "scope": "Public A, final turn. Counts of observed launches, including identical check fragments after a previous successful command. Files can change between checks. No deduction of avoidable spend, coverage or misleading claims. Unknown exit includes tool errors.",
        "panel": sha(opts.panel),
        "collector": sha(Path(__file__)),
        "summary": summary,
        "open_or_not_eligible": cases,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (
        "root",
        "original",
        "runner",
        "settings",
        "output",
        "receipt",
        "panel",
        "report",
    ):
        parser.add_argument(name, type=Path)
    options = parser.parse_args()
    if options.report.exists():
        parser.error("new output required")
    save(options.report, analyze(options))
