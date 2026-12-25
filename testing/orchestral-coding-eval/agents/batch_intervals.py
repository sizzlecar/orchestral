"""Decompose elapsed time before an interrupted A panel's last complete task."""

import argparse
import re
from collections import Counter
from pathlib import Path

from a_receipts import read, validate_checks
from a_replacement import attempt_dir
from action_trace import load
from exercises import HERE, save, sha
from meter_timing import measure
from prefix_charges import profile
from response_rounds import matched
from score import calls_in_order, read_lines, tally


def breakdown(batches, elapsed_ms):
    """Attribute only observed gaps, including all sibling actions exactly once."""
    counts = Counter(turns=1, elapsed_ns=elapsed_ms * 1_000_000)
    first = next(
        (i for i, (kind, _, _) in enumerate(batches) if kind == "with_edit"),
        len(batches),
    )
    counts["turns_with_edit"] = int(first < len(batches))
    for index, (kind, row, actions) in enumerate(batches):
        phase = "before" if index < first else "after" if index > first else "edit"
        timing = row["timing_ns"]
        duration = timing["eof"] - timing["upstream"]
        if duration < 0:
            raise ValueError("negative upstream interval")
        counts["requests"] += 1
        counts["upstream_ns"] += duration
        counts[phase + "_upstream_ns"] += duration
        if index + 1 == len(batches):
            continue
        gap = batches[index + 1][1]["timing_ns"]["upstream"] - timing["eof"]
        if gap < 0:
            raise ValueError("ambiguous overlapping requests")
        commands = [
            a.args["cmd" if a.tool == "exec_command" else "command"]
            for a in actions
            if a.tool in ("exec_command", "bash")
        ]
        tests = [s.strip() for s in commands if re.search(r"\bcargo\s+test\b", s)]
        counts["between_ns"] += gap
        counts[phase + "_between_ns"] += gap
        if tests:
            group = "test"
            whole = any(re.fullmatch(r"cargo test -p [\w-]+", s) for s in tests)
            if whole:
                counts["whole_package_batches"] += 1
                counts["whole_package_ns"] += gap
            counts[phase + "_test_ns"] += gap
        else:
            group = "poll" if kind == "poll_only" else "other"
        counts[group + "_batches"] += 1
        counts[group + "_ns"] += gap
    edge = counts["elapsed_ns"] - counts["upstream_ns"] - counts["between_ns"]
    if not batches or edge < 0:
        raise ValueError("unreconciled CLI interval")
    counts["edge_ns"] = edge
    return counts


def report(args):
    plan = read(args.registered)
    original = read(args.charges)
    if profile(args.root, args.registered, read(args.closure)) != original:
        raise ValueError("missing prior evidence")
    tasks = {t["id"]: t for t in read(HERE.parent / "tasks.json")["tasks"]}
    seen = set()
    samples = {}
    for entry in plan["order"]:
        task, rep, arm = entry
        if task not in original["tasks"]:
            continue
        folder = attempt_dir(args.root, plan, entry)
        result = read(folder / "result.json")
        checks = result["verification"]
        if [task, rep] != [result["task"], result["repetition"]] or not checks:
            raise ValueError("missing attempt")
        verified = validate_checks(tasks[task], checks, folder / "verification")
        passed = verified and result["status"] == "passed" and not result["violations"]
        paths = folder / "meter"
        usage = tally(paths, len(result["turns"]), plan["model"], seen)
        if usage["issues"]:
            raise ValueError("invalid accounting")
        counts = Counter(
            attempts=1, automated=int(passed), independent_checks=int(verified)
        )
        for turn, item in enumerate(result["turns"], 1):
            records = calls_in_order(paths / f"turn-{turn}.jsonl")
            measured = measure(records, read_lines(paths / f"turn-{turn}.starts"))
            rounds = list(
                matched(records, load(folder, arm, turn, expand_artifacts=False))
            )
            times = breakdown(rounds, item["elapsed_ms"])
            window = measured["upstream_to_eof"]
            if (
                window["active"] != times["upstream_ns"]
                or window["between"] != times["between_ns"]
            ):
                raise ValueError("meter mismatch")
            counts.update(times)
        if counts["requests"] != usage["observed"]["requests"]:
            raise ValueError("request mismatch")
        group = samples.setdefault((task, rep), {})
        if arm in group:
            raise ValueError("duplicate client")
        group[arm] = counts
    arms = plan["clients"]
    if set(samples) != {(t, r) for t in original["tasks"] for r in range(1, 6)} or any(
        set(s) != set(arms) for s in samples.values()
    ):
        raise ValueError("incomplete group")

    def totals(rows):
        result = {a: Counter() for a in arms}
        for row in rows:
            for a, c in row.items():
                result[a].update(c)
        return result

    return {
        "scope": "Historical A diagnostics. Upstream send to EOF includes transport. Attribute gaps to the preceding batch by proposed cargo test, empty poll, or other. Whole package is a subset with a literal cargo test -p PACKAGE. Includes other actions, refusals, local processing and overhead. No claim of avoidable time or successful command. Edge is CLI time outside meter windows.",
        "driver": sha(Path(__file__)),
        "charges": sha(args.charges),
        "all": totals(samples.values()),
        "common_automated": totals(
            s for s in samples.values() if all(c["automated"] for c in s.values())
        ),
        "tasks": {
            t: totals(s for (task, _), s in samples.items() if task == t)
            for t in original["tasks"]
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registered", "closure", "charges", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("require fresh output")
    save(args.output, report(args))
