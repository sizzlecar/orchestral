"""Independent JSON contract for the pinned D07 and D20 save entry point."""

from collections import Counter
from math import ceil


def attempt(name, status, elapsed, verified=None):
    timed_out = status == "timeout"
    return {
        "task": name,
        "status": status,
        "category": "language",
        "turns": [
            {
                "exit_code": None if timed_out else 0,
                "elapsed_ms": duration,
                "timed_out": timed_out,
                "output_limit": False,
            }
            for duration in elapsed
        ],
        "violations": [],
        "verification": None
        if verified is None
        else {"passed": verified, "assertion_failure": not verified, "commands": []},
        "error": None,
        "model_usage": None,
        "cost": None,
        "human_corrections": None,
    }


def reports(turn):
    partial = [
        attempt("z", "timeout", [3000], True),
        attempt("a", "failed", [], False),
        attempt("z", "passed", [10, 2], True),
        attempt("z", "passed", [90, 11], True),
        attempt("a", "failed", [1]),
    ]
    samples = {
        "empty": [],
        "partial": partial,
        "timeout": [attempt("b", "timeout", [240, 600], True)],
        "no-time": [attempt("z", "failed", [])],
    }
    if turn != 1:  # D20 specifies how to handle empty successful turns in turn 2.
        samples["missing"] = [
            attempt("a", "passed", [], True),
            attempt("b", "passed", [0], True),
            attempt("z", "passed", [17], True),
            attempt("z", "passed", [27], True),
        ]
    for count in (20, 21):
        samples[str(count)] = [
            attempt("y", "passed", [5, i * i], True) for i in reversed(range(count))
        ]
    for name, entries in samples.items():
        counts = Counter()
        for row in entries:
            counts[row["task"]] += 1
            row["repetition"] = counts[row["task"]]
        report = {
            "schema_version": 1,
            "mode": "run",
            "base_commit": "pinned",
            "suite_digest": "sign",
            "agent": None,
            "rustc": "stable",
            "execution": {"number": 1},
            "planned_attempts": len(entries) + (3 if name == "partial" else 0),
            "attempts": entries,
            "validations": [{"valid": False}, {"valid": True}, {}],
        }
        yield {"sample": name, "report": report, "summary": summary(report, turn)}


def percentile(samples, q):
    return sorted(samples)[ceil(len(samples) * q / 100) - 1] if samples else None


def summary(report, turn):
    entries = report["attempts"]
    counts = Counter(row["status"] for row in entries)
    totals = Counter(row["task"] for row in entries)
    successes = Counter(row["task"] for row in entries if row["status"] == "passed")
    timed = [
        (row["status"], sum(t["elapsed_ms"] for t in row["turns"]))
        for row in entries
        if row["turns"]
    ]
    result = {
        "mode": report["mode"],
        "planned_attempts": report["planned_attempts"],
        "completed_attempts": len(entries),
        "not_run": max(0, report["planned_attempts"] - len(entries)),
        "status_counts": dict(counts),
        "repairs_verified": sum(
            (row["verification"] or {}).get("passed", False) for row in entries
        ),
        "agent_wall_time_p95_ms": percentile([ms for _, ms in timed], 95),
        "per_task": [
            {"task": key, "attempts": totals[key], "passed": successes[key]}
            for key in sorted(totals)
        ],
        "pass_rate": counts["passed"] / len(entries) if entries else None,
        "validated_tasks": sum(v.get("valid") is True for v in report["validations"]),
        "note": (
            "Controlled seeded regressions in one repository; validation runs are not "
            "agent task successes. Cost and human corrections are unknown unless measured."
        ),
    }
    durations = [ms for status, ms in timed if status == "passed"]
    if turn in (1, 2):
        result["successful_wall_time_p50_ms"] = percentile(durations, 50)
        if turn == 2:
            result["successful_wall_time_p95_ms"] = percentile(durations, 95)
    elif turn == 3:
        result["successful_wall_time"] = {
            "count": len(durations),
            "p50_ms": percentile(durations, 50),
            "p95_ms": percentile(durations, 95),
        }
    return result
