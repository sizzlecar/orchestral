"""Find passing Cargo checks shared by good and faulty repairs on a completed A task."""

import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path

from a_campaign import REPEATS, SUITE, rotation
from a_receipts import read, validate_checks
from action_trace import direct_test, passing_tests
from exercises import HERE, sha
from repair_review import turn


def checks(packet):
    """Group by exact invocation and positive test names. Do not infer last relevant edit."""
    edits = packet["edit_observations"]
    last = max((e["end"] for e in edits if e["end"] is not None), default=None)
    suites = {}
    for run in packet["commands"]:
        if (
            run["exit"] != 0
            or run["end"] is None
            or run["tool_error"]
            or run["interactive"]
            or not run["complete_output"]
            or not direct_test(run["command"])
        ):
            continue
        names = sorted(passing_tests(run["output"]))
        if not names:
            continue
        value = json.dumps([run["command"], names], separators=(",", ":")).encode()
        key = (hashlib.sha256(value).hexdigest(), len(names))
        after = bool(
            last is not None
            and run["start"] > last
            and all(e["end"] is not None and not e["error"] for e in edits)
        )
        suites[key] = suites.get(key, False) or after
    return suites


def diagnose(root, registration, name):
    plan = read(registration)
    arms = list(plan["clients"])
    catalog = HERE.parent / "tasks.json"
    if (
        plan != read(root / "plan.json")
        or plan["catalog"] != sha(catalog)
        or plan["suite"] != SUITE
        or plan["order"] != rotation(plan["tasks"], arms)
        or name not in plan["tasks"]
    ):
        raise ValueError("unregistered task")
    task = next(t for t in read(catalog)["tasks"] if t["id"] == name)
    targets = {test for check in task["checks"] for test in check["fail_to_pass"]}
    summary, records = {}, {}
    for pos, arm in enumerate(arms):
        client = "orch" if arm == "baseline" else arm
        jobs = root / "jobs" / f"client-{pos}"
        report = read(jobs / "report.json")
        rows = [r for r in report["attempts"] if r["task"] == name]
        if (
            report["agent"]["name"] != arm
            or report["base_commit"] != plan["base"]
            or report["execution"]["runner_binary_digest"] != plan["runner"]
            or report["suite_digest"] != SUITE
            or [r["repetition"] for r in rows] != list(range(1, REPEATS + 1))
        ):
            raise ValueError("incomplete or mismatched client")
        counts = Counter()
        for r in rows:
            rep = r["repetition"]
            folder = jobs / name / f"attempt-{rep}"
            manifest = read(folder / "meter/manifest.json")
            if (
                read(folder / "result.json") != r
                or manifest["client"] != client
                or manifest["model"] != plan["model"]
                or manifest["reasoning"] != plan["effort"]
                or manifest["limits"] != plan["limits"][1:]
                or manifest["binary"] != plan["clients"][arm]
                or manifest["sources"] != plan["native"]
            ):
                raise ValueError("attempt identity mismatch")
            result = r["verification"]
            verified = bool(
                result and validate_checks(task, result, folder / "verification")
            )
            failed = bool(
                result
                and result["assertion_failure"]
                and any(
                    targets.intersection(c["failed_tests"]) for c in result["commands"]
                )
            )
            counts["recorded"] += 1
            counts["verified_patch"] += verified
            counts["target_failed"] += failed
            if len(r["turns"]) != 1 + int(task.get("inspect_first", False)):
                continue
            packet, audit = turn(
                folder, client, len(r["turns"]), r["turns"][-1], targets
            )
            if audit["trace"] is None:
                continue
            counts["readable"] += 1
            counts["direct_target_pass"] += audit["trace"]["direct_target_pass"]
            for (digest, total), after in checks(packet).items():
                group = records.setdefault(
                    digest,
                    {
                        "named_tests": total,
                        "attempts": 0,
                        "after_recorded_edits": 0,
                        "independently_verified": 0,
                        "target_failures": [],
                    },
                )
                group["attempts"] += 1
                group["after_recorded_edits"] += after
                group["independently_verified"] += verified
                if failed:
                    group["target_failures"].append([arm, rep, after])
        summary[arm] = dict(counts)
    return {
        "scope": "Completed task diagnostic only. Shared checks have identical passing commands and test names for independently passing and failing patches. Timing refers to observed edit tools only. No coverage or delivery verdict.",
        "task": name,
        "registration": sha(registration),
        "arms": summary,
        "shared_checks": {
            k: v
            for k, v in records.items()
            if v["independently_verified"] and v["target_failures"]
        },
        "sources": {
            n: sha(HERE / n)
            for n in (
                "validation_gaps.py",
                "action_trace.py",
                "a_receipts.py",
                "repair_review.py",
            )
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("registration", type=Path)
    parser.add_argument("task")
    args = parser.parse_args()
    print(json.dumps(diagnose(args.root, args.registration, args.task), indent=2))
