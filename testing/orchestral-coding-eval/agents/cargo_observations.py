"""Attribute visible Cargo times and check coverage in an audited single-turn A panel."""

import argparse
import re
from collections import Counter
from pathlib import Path

from a_receipts import read, validate_checks
from a_replacement import attempt_dir
from action_trace import direct_test, executions, load
from batch_intervals import report as intervals
from exercises import HERE, save, sha
from score import calls_in_order
from verification_coverage import evidence

PROFILE = re.compile(
    r"^\s*Finished `test` profile .+ in (?:(\d+)m )?(\d+)(?:\.(\d{1,3}))?s$",
    re.MULTILINE,
)
SUMMARY = re.compile(
    r"^test result: (?:ok|FAILED)\. .+; finished in (\d+)(?:\.(\d{1,3}))?s$",
    re.MULTILINE,
)


def milliseconds(seconds, fraction):
    return int(seconds) * 1000 + int(fraction.ljust(3, "0"))


def durations(commands):
    counts = Counter()
    for job in commands:
        if not direct_test(job.command):
            continue
        counts["proposed"] += 1
        if job.interactive or not job.complete_output or job.exit_code not in (0, 101):
            counts["unmeasured"] += 1
            continue
        text = job.stdout + "\n" + job.stderr
        builds = PROFILE.findall(text)
        suites = SUMMARY.findall(text)
        if (
            len(builds) != len(job.command.split("&&"))
            or not suites
            or len(suites) != text.count("test result:")
        ):
            counts["unmeasured"] += 1
            continue
        counts["measured"] += 1
        counts["build_ms"] += sum(
            int(m or 0) * 60000 + milliseconds(s, f) for m, s, f in builds
        )
        ms = sum(milliseconds(s, f) for s, f in suites)
        counts["suite_ms"] += ms
        if re.fullmatch(r"cargo test -p [\w-]+", job.command.strip()):
            counts["package"] += 1
            counts["package_suite_ms"] += ms
    return counts


def report(args):
    audited = intervals(args)
    if audited != read(args.intervals):
        raise ValueError("interval audit mismatch")
    plan = read(args.registered)
    tasks = {t["id"]: t for t in read(HERE.parent / "tasks.json")["tasks"]}
    groups = {}
    for entry in plan["order"]:
        task, rep, client = entry
        if task not in audited["tasks"]:
            continue
        folder = attempt_dir(args.root, plan, entry)
        result = read(folder / "result.json")
        if len(result["turns"]) != 1:
            raise ValueError("requires one turn")
        checks = tasks[task]["checks"]
        verified = validate_checks(
            tasks[task], result["verification"], folder / "verification"
        )
        ok = verified and result["status"] == "passed" and not result["violations"]
        actions = load(folder, client, 1)
        calls = calls_in_order(folder / "meter/turn-1.jsonl")
        cov = evidence(actions, calls, checks)
        row = durations(executions(actions))
        row.update(
            attempts=1,
            automated=int(ok),
            target=cov.get("target", 0),
            both=cov.get("both", 0),
        )
        groups.setdefault((task, rep), {})[client] = row

    def sum_rows(rows):
        total = {c: Counter() for c in plan["clients"]}
        for group in rows:
            for c, values in group.items():
                total[c].update(values)
        return total

    common = {
        k: v for k, v in groups.items() if all(row["automated"] for row in v.values())
    }
    complete = [
        v for v in common.values() if not any(row["unmeasured"] for row in v.values())
    ]
    return {
        "scope": (
            "Cargo and libtest self-reports only, including failed reproductions. "
            "Direct cargo test commands with a recognized build and suite summary. "
            "Unmeasured proposals include rejected tools and incomplete outputs. "
            "Other shell forms are outside these sums. Durations may overlap. "
            "Target and both count positive evidence after the last edit, independent of timing. "
            "These are observations, not scores or estimates of wall time saved."
        ),
        "intervals": sha(args.intervals),
        "driver": sha(Path(__file__)),
        "all": sum_rows(groups.values()),
        "common_automated": sum_rows(common.values()),
        "common_with_all_direct_measured": sum_rows(complete),
        "common_by_task": {
            t: sum_rows(v for (task, _), v in common.items() if t == task)
            for t in audited["tasks"]
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registered", "closure", "charges", "intervals", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("require fresh output")
    save(args.output, report(args))
