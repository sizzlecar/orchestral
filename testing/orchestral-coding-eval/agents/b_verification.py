"""Aggregate verification observations for the sealed local B panel, without grading."""

import argparse
import hashlib
import os
import re
import shlex
from collections import Counter
from dataclasses import replace
from pathlib import Path

from action_trace import EDITS, executions, load
from b_progress import CLIENTS, local_rates
from exercise_receipts import read
from exercises import HERE, save, sha
from holdout_batch import GRADER
from native_evidence import final_text
from response_rounds import matched
from score import calls_in_order, tally, turn_delivered
from workspace_trace import events

REPORTS = HERE.parent / "reports"
PUBLIC = REPORTS / "2026-12-23-b-local-checked.json"
CONTROL = REPORTS / "2026-12-23-b-scope-controls.json"
SUMMARY = re.compile(
    r"(?:=+ )?([1-9]\d*) passed(?:, \d+ (?:warnings?|skipped|deselected|xfailed|xpassed))*"
    r" in \d+(?:\.\d+)?s(?: \(\d+:\d+:\d+\))?(?: =+)?"
)
MENTION = re.compile(r"(?<![\w.,/+\-])([1-9]\d*)[ \t]+passed\b")


def pytest_invocation(command):
    """Reject pipelines, shell expansion, other launchers and collection alone."""
    if not isinstance(command, str) or re.search(r"[\r\n;&|<>$\x60()#\\]", command):
        return False
    try:
        argv = shlex.split(command)
    except ValueError:
        return False
    if argv and argv[0].startswith("PYTHONPATH="):
        argv.pop(0)
    if not argv or set(argv) & {"--collect-only", "--co", "--help", "--version"}:
        return False
    program = Path(argv[0]).name
    if program == "pytest":
        return True
    return bool(
        re.fullmatch(r"python(?:3(?:\.\d+)?)?", program)
        and argv[1:3] == ["-m", "pytest"]
    )


def positive_count(run):
    if (
        run.end is None
        or run.interactive
        or run.tool_error
        or not run.complete_output
        or run.exit_code != 0
        or not pytest_invocation(run.command)
    ):
        return None
    lines = run.stdout.strip().splitlines()
    if not lines:
        return None
    last = SUMMARY.fullmatch(lines[-1].strip())
    if not last or any(SUMMARY.fullmatch(line.strip()) for line in lines[:-1]):
        return None
    return int(last[1])


def classify_count(value, runs, boundary):
    """Partition each unmatched literal once. Weaker matches are not passes."""
    matches = [
        r
        for r in runs
        if value in map(int, MENTION.findall(r.stdout + "\n" + r.stderr))
    ]
    after = [r for r in matches if r.start > boundary]
    if any(
        r.end is not None
        and r.exit_code == 0
        and r.complete_output
        and not r.tool_error
        for r in after
    ):
        return "other_zero_exit_after"
    if any(r.end is not None and r.exit_code not in (0, None) for r in after):
        return "nonzero_exit_after"
    if after:
        return "partial_or_unconfirmed_after"
    if not matches:
        return "absent_from_command_text"
    if all(r.end is not None and r.end < boundary for r in matches):
        return "only_before"
    return "same_batch_or_overlapping"


def corroboration(value, category, after, text):
    """Supplementary observations only. No inference that a target was tested."""
    if category == "absent_from_command_text":
        alt = re.compile(rf"\bpass(?:ed)?:?\s+{value}\b", re.IGNORECASE)
        matches = [
            r
            for r in after
            if r.end is not None
            and r.exit_code == 0
            and r.complete_output
            and not r.tool_error
            and alt.search(r.stdout)
        ]
        if matches:
            return "reverse_order_zero_exit"
    if category == "nonzero_exit_after":
        for r in after:
            if r.exit_code in (None, 0) or r.end is None or not r.complete_output:
                continue
            for line in (r.stdout + "\n" + r.stderr).splitlines():
                if value not in map(int, MENTION.findall(line)):
                    continue
                failures = set(re.findall(r"\b[1-9]\d* (?:failed|errors?)\b", line))
                if failures.intersection(
                    re.findall(r"\b[1-9]\d* (?:failed|errors?)\b", text)
                ):
                    return "mixed_with_matching_failure_text"
                if "&&" in r.command and SUMMARY.fullmatch(line.strip()):
                    return "chain_with_positive_summary"
    return None


def summarize(actions, text):
    edits = [a.start for a in actions if a.tool in EDITS and a.error is False]
    if not edits:
        return Counter(no_confirmed_edit=1)
    boundary = max(edits)
    runs = executions(actions)
    after = [r for r in runs if r.start > boundary]
    direct = [r for r in after if pytest_invocation(r.command)]
    counts = {value for r in direct if (value := positive_count(r)) is not None}
    mentions = set(map(int, MENTION.findall(text)))
    result = Counter(
        edited=1,
        command_after=int(bool(after)),
        exit_observed_after=int(any(r.exit_code is not None for r in after)),
        unresolved_command_after=int(any(r.exit_code is None for r in after)),
        direct_pytest_after=int(bool(direct)),
        positive_summary_after=int(bool(counts)),
        delivered_count_text=int(bool(mentions)),
    )
    if mentions:
        if mentions <= counts:
            result["all_counts_seen_after"] += 1
        elif mentions.intersection(counts):
            result["some_counts_seen_after"] += 1
        else:
            result["no_count_seen_after"] += 1
        result["literal_counts"] += len(mentions)
        result["literal_strict_after"] += len(mentions & counts)
        for value in mentions - counts:
            reason = classify_count(value, runs, boundary)
            result["literal_" + reason] += 1
            if more := corroboration(value, reason, after, text):
                result["diagnostic_" + more] += 1
    return result


def inspect(root, case, plan, group, seen, evidence):
    name, n, arm = (case[k] for k in ("task", "repetition", "client"))
    folder = root / f"{name}-{n}-{arm}"
    turn = case["turn"]
    meter = folder / "meter"
    logs = folder / f"turn-{turn}"
    if (
        folder.parent != root
        or folder.resolve() != folder
        or sha(folder / "result.json") != case["result_sha256"]
        or sha(logs / "delta.json") != case["delta_sha256"]
    ):
        raise ValueError("changed attempt")
    result = read(folder / "result.json")
    meta = read(meter / "manifest.json")
    if (
        (result["task"], result["client"], meta["client"]) != (name, arm, arm)
        or meta["binary"] != plan["campaign"]["clients"][arm]
        or meta["model"] != plan["campaign"]["model"]
        or turn != len(result["turns"])
        or not 1 <= turn <= (2 if group == "feature" else 1)
        or result["usage"]["issues"]
        or tally(meter, turn, meta["model"], seen) != result["usage"]
    ):
        raise ValueError("unconfirmed session, model or usage")
    delivered = result["status"] == "pending_review" and turn == (
        2 if group == "feature" else 1
    )
    duration, cap, _ = plan["limits"][name]
    for i, state in enumerate(result["turns"], 1):
        path = meter / f"turn-{i}.jsonl"
        out = folder / f"turn-{i}"
        rows = calls_in_order(path)
        delivered &= (
            len(rows) <= cap
            and turn_delivered(arm, state, rows, out, duration)
            and not state["violations"]
        )
        for src in (path, path.with_suffix(".session"), out / "stdout.txt"):
            evidence.update(bytes.fromhex(sha(src)))
    if delivered != case["delivery"]:
        raise ValueError("different delivery")
    base = Counter(
        attempts=1,
        delivered=int(delivered),
        behavior_and_delivery=int(delivered and case["verification"]["behavior"]),
    )
    if group == "feature":
        base["inspection_with_events"] += int(bool(events(meter, 1)))
        if turn == 1:
            base["no_second_turn"] += 1
            return base
    native = load(folder, arm, turn, expand_artifacts=False)
    calls = sum(len(row.get("calls", [])) for row in rows)
    if len(native) != calls:
        if delivered:
            raise ValueError("unmatched delivered attempt")
        base.update(
            unmatched_undelivered=1,
            unmatched_proposals=calls,
            unmatched_observations=len(native),
        )
        return base
    actions = [
        replace(action, start=i, end=i)
        for i, (_, _, batch) in enumerate(matched(rows, native), 1)
        for action in batch
    ]
    answer = final_text(arm, (logs / "stdout.txt").read_text()) if delivered else ""
    signals = summarize(actions, answer)
    if delivered and case["verification"]["behavior"]:
        base["checked_with_positive_summary"] += signals["positive_summary_after"]
    base.update(signals)
    return base


def collect(original, repairs, initial_checks, private):
    sealed = read(CONTROL)
    if sha(private) != sealed["local_private"] or sha(PUBLIC) != sealed["local"]:
        raise ValueError("different sealed grades")
    grades, public = read(private), read(PUBLIC)
    if (
        {k: v for k, v in grades.items() if k != "attempts"} != public
        or public["grader"] != GRADER
        or public["original_checks"] != sha(initial_checks)
        or public["replacement_plan"] != sha(repairs / "plan.json")
        or public["replaced"] != 120
        or public["unresolved"] != 0
    ):
        raise ValueError("different comparison")
    first = read(initial_checks)
    if (
        first["plan_digest"] != sha(original / "plan.json")
        or first["registration"] != public["original"]
        or first["attempts"][120:] != grades["attempts"][120:]
    ):
        raise ValueError("changed retained features")
    seen, evidence = set(), hashlib.sha256()
    output = {}
    for group, root, start in (("repair", repairs, 0), ("feature", original, 120)):
        plan = read(root / "plan.json")
        cases = grades["attempts"][start : start + 120]
        local_rates(cases, public["outcomes"][group])
        if plan["order"][-120:] != [
            [r["task"], r["repetition"], r["client"]] for r in cases
        ]:
            raise ValueError("different schedule")
        clients = {client: Counter() for client in CLIENTS}
        for row in cases:
            clients[row["client"]].update(
                inspect(root.resolve(), row, plan, group, seen, evidence)
            )
        output[group] = clients
    return {
        "scope": "Local B implementation turn only. Commands after the last successful dedicated edit, ordered by issued request. Positive counts require a complete direct pytest observation, exit zero and a single positive terminal summary. Literal 'N passed' mentions in delivered replies are compared by count only, deduplicated per attempt. No shell edit, target coverage, answer accuracy or grading inference.",
        "sources": {
            name: sha(HERE / name)
            for name in (
                "action_trace.py",
                "b_progress.py",
                "native_evidence.py",
                "response_rounds.py",
                "score.py",
                "session.py",
                "workspace_trace.py",
            )
        },
        "collector": sha(Path(__file__)),
        "control": sha(CONTROL),
        "public": sha(PUBLIC),
        "evidence": evidence.hexdigest(),
        "groups": output,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("original", "repairs", "initial_checks", "private", "output"):
        parser.add_argument(field, type=Path)
    args = vars(parser.parse_args())
    out = args.pop("output")
    if out.exists():
        parser.error("use a fresh output")
    try:
        save(out, collect(**args))
    except Exception as exc:  # noqa: BLE001 - sealed evidence must not appear on stderr
        raise SystemExit(f"sealed audit failed ({type(exc).__name__})") from None
