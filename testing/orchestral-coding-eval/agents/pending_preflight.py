"""Bind the pending-exit study to its original repairs and independent controls."""

import argparse
import os
from pathlib import Path

from a_campaign import (
    FOREGROUND_CATALOG,
    FOREGROUND_TASKS,
    HERE,
    LAST_STEP_CATALOG,
    LAST_STEP_TASKS,
    PENDING_CATALOG,
    PENDING_TASKS,
    RESUME_CATALOG,
    RESUME_TASKS,
    SILENT_CATALOG,
    SILENT_TASKS,
    SUITES,
)
from a_receipts import read, validate_checks
from exercises import save, sha


def check_run(folder, plan, tasks, names):
    raw = folder / "report.json"
    report = read(raw)
    execution = report["execution"]
    if (
        report["mode"] != "validation"
        or report["attempts"]
        or report["base_commit"] != plan["base"]
        or report["suite_digest"] != plan["suite"]
        or execution["runner_binary_digest"] != plan["runner"]
        or execution["cargo_config_digest"] != plan["native"]["cargo-config.toml"]
        or execution["tasks"] != names
        or not execution["warm_dependencies"]
        or [v["task"] for v in report["validations"]] != names
    ):
        raise ValueError("wrong validation run")
    proof = []
    for row in report["validations"]:
        name = row["task"]
        task = tasks[name]
        pos = folder / name / "reference"
        neg = folder / name / "regression"
        if (
            row["valid"] is not True
            or not validate_checks(task, row["reference"], pos)
            or not validate_checks(task, row["regression"], neg, seeded=True)
        ):
            raise ValueError("unsound control")
        proof.append(
            {
                "task": name,
                "fail_to_pass": sum(len(c["fail_to_pass"]) for c in task["checks"]),
                "pass_to_pass": sum(len(c["pass_to_pass"]) for c in task["checks"]),
                "stdout": [
                    sha(d / str(i) / "stdout.txt")
                    for d in (pos, neg)
                    for i in range(len(task["checks"]))
                ],
            }
        )
    return {"report": sha(raw), "validations": proof}


def check(registration, dirs):
    plan = read(registration)
    if plan["catalog"] == FOREGROUND_CATALOG:
        source, expected, names, n = (
            "foreground-transfer",
            FOREGROUND_CATALOG,
            FOREGROUND_TASKS,
            0,
        )
    elif plan["catalog"] == RESUME_CATALOG:
        source, expected, names, n = "resume-transport", RESUME_CATALOG, RESUME_TASKS, 1
    elif plan["catalog"] == SILENT_CATALOG:
        source, expected, names, n = "silent-output", SILENT_CATALOG, SILENT_TASKS, 1
    elif plan["catalog"] == LAST_STEP_CATALOG:
        source, expected, names, n = "last-step", LAST_STEP_CATALOG, LAST_STEP_TASKS, 1
    else:
        source, expected, names, n = "pending-exit", PENDING_CATALOG, PENDING_TASKS, 2
    catalog = HERE.parent / "development" / (source + ".json")
    tasks = {t["id"]: t for t in read(catalog)["tasks"]}
    if (
        sha(catalog) != expected
        or plan["catalog"] != expected
        or plan["suite"] != SUITES[expected]
        or plan["tasks"] != list(names)
        or plan["original"] != plan["tasks"][:n]
        or plan["transfer"] != plan["tasks"][n:]
        or len(dirs) != 3
        or len({p.resolve() for p in dirs}) != 3
    ):
        raise ValueError("need one full validation and two fresh transfer validations")
    checks = [
        check_run(d, plan, tasks, plan["tasks"] if i == 0 else plan["transfer"])
        for i, d in enumerate(dirs)
    ]
    if len({c["report"] for c in checks}) != 3:
        raise ValueError("duplicated validation evidence")
    return {
        "scope": "Original repairs checked again once. Three fresh immutable repairs checked three times. No model calls."
        if n
        else "Five foreground transfer cases checked three times. Prior registration is separate. No model calls.",
        "registration": sha(registration),
        "checker": sha(Path(__file__)),
        "checks": checks,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("registration", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("runs", type=Path, nargs=3)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("use fresh output")
    save(args.output, check(args.registration, args.runs))
