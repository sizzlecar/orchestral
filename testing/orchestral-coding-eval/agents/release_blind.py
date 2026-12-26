"""One blinded repair and one feature, sampled independently of historical scores."""

import argparse
import hashlib
import os
import subprocess
import sys
from pathlib import Path

import exercises
from exercise_receipts import read
from exercises import HERE, HOLDOUT, holdout, limits, plan, save, sha
from holdout_batch import GRADER
from meter import check_upstream
from native import provider_key

REPORTS = HERE.parent / "reports"
REFERENCE = REPORTS / "2026-12-26-release-resume.json"
SECONDS = 4500
COST = 0.50
REPAIR_COST = 0.18
REPAIR_SECONDS = 2100


def sample(cases):
    chosen = []
    for n in (1, 2):
        pool = [name for name, task in cases.items() if len(task["turns"]) == n]
        if len(pool) != 8:
            raise ValueError("unexpected stratum")
        chosen.append(
            min(
                pool,
                key=lambda key: hashlib.sha256(f"{HOLDOUT}:{key}".encode()).digest(),
            )
        )
    return chosen


def registration(folder, settings, *, repair_only=False):
    cases = holdout(folder)
    names = sample(cases)[: 1 if repair_only else 2]
    tasks = [cases[key] for key in names]
    ref = read(REFERENCE)["plan"]
    roster = {key: ref["configs"][key]["client"] for key in ref["order"]}
    if (
        settings["identities"] != roster
        or settings["model"] != ref["model"]
        or settings["cap"] != (REPAIR_COST if repair_only else COST)
        or settings["limits"] != [32, 4096]
    ):
        raise ValueError("not the candidate or expected limits")
    if sha(HERE / "holdout_checks.py") != GRADER or any(
        sha(Path(settings["tools"][k])) != v["sha256"] for k, v in roster.items()
    ):
        raise ValueError("binary or independent grader drift")
    if any(sha(HERE / k) != v for k, v in ref["sources"].items()):
        raise ValueError("instrumentation drift since the two-turn check")
    files = [
        "release_blind.py",
        "exercise_receipts.py",
        "exercise_stage.py",
        "exercises.py",
        "holdout_batch.py",
        "holdout_checks.py",
        "score.py",
    ]
    return {
        "scope": "Replay the same single-turn stratum after isolating Python caches. One attempt each. No replacements or stage score."
        if repair_only
        else "One local task per turn-count stratum by lowest SHA256(lock hash + colon + task ID). No selection by outcome, replacement, prompt inspection, answer review or stage score.",
        "reference": sha(REFERENCE),
        "holdout": HOLDOUT,
        "revision": ref["revision"],
        "clients": roster,
        "model": ref["model"],
        "effort": "medium",
        "order": [list(t) for t in plan(tasks, 1)],
        "limits": {key: list(limits(cases[key])) for key in names},
        "seconds": REPAIR_SECONDS if repair_only else SECONDS,
        "cap": settings["cap"],
        "python": sha(Path(sys.executable)),
        "native": ref["sources"],
        "config": sha(exercises.practice.REPO / "configs/orchestral.cli.yaml"),
        "files": {k: sha(HERE / k) for k in files},
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("folder", type=Path)
    ap.add_argument("settings", type=Path)
    ap.add_argument("work", type=Path)
    ap.add_argument("--live")
    ap.add_argument("--repair-only", action="store_true")
    args = ap.parse_args()
    os.umask(0o077)
    work = args.work.resolve()
    opts = read(args.settings)
    opts.update(cap=REPAIR_COST if args.repair_only else COST, limits=[32, 4096])
    meta = registration(args.folder, opts, repair_only=args.repair_only)
    params = work / "settings.json"
    frozen = work / "registration.json"
    if not args.live:
        work.mkdir()
        save(params, opts)
        meta["settings"] = sha(params)
        save(frozen, meta)
        print(sha(frozen))
        return
    meta["settings"] = sha(params)
    if (
        sha(frozen) != args.live
        or read(frozen) != meta
        or read(params) != opts
        or (work / "ledger.jsonl").exists()
        or (work / "live").exists()
    ):
        raise ValueError("changed or previously used registration")
    if not provider_key():
        raise ValueError("provider unavailable")
    check_upstream(opts.get("connect_port"))
    cmd = [
        sys.executable,
        "-B",
        str(HERE / "exercises.py"),
        str(work / "live"),
        "--live",
        "--settings",
        str(params),
        "--holdout",
        str(args.folder),
        "--metered-stage-seconds",
        str(meta["seconds"]),
    ]
    for name in meta["limits"]:
        cmd.extend(["--task", name])
    with (work / "private.log").open("xb") as log:
        result = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, check=False)
    save(work / "exit.json", {"exit": result.returncode})
    raise SystemExit(result.returncode)


if __name__ == "__main__":
    main()
