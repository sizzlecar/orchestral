"""Check submitted test instructions separately from the fixed behavior grader."""

import argparse
import os
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

from bytecode_cases import cases
from checks.readme import check
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from practice_checks import run_probe

PROBE = Path(check.__file__).resolve()


def replay(trial, case, entry):
    turn = trial / "turn-1"
    if entry["result"] != sha(trial / "result.json") or entry["delta"] != sha(
        turn / "delta.json"
    ):
        raise ValueError("unbound submission")
    with tempfile.TemporaryDirectory() as tmp:
        scratch = Path(tmp).resolve()
        root = scratch / "workspace"
        practice.prepare(case, root)
        if snapshot(root)[0] != read(trial / "initial.json"):
            raise ValueError("wrong initial state")
        changed = overlay(root, turn)
        cached = [root / k for k in changed if k.endswith(".pyc")]
        if len(cached) != entry["excluded_pyc"]:
            raise ValueError("cache count differs from behavioral replay")
        for path in cached:
            path.unlink()
        stats, log = run_probe(case["id"], root, scratch, checks=PROBE.parent)
    return {
        "exit": stats["exit"],
        "timeout": stats["timeout"],
        "tests": check.count_success(log.rstrip().rsplit(b"\n", 1)[0])
        if stats["behavior"]
        else None,
        "bytecode_files": len(cached),
    }, log


def review(root, registration, behavior, output):
    report = read(behavior)
    plan = read(registration)
    seq = [[r["task"], r["repetition"], r["arm"]] for r in report["attempts"]]
    if (
        plan["panel"] != "bytecode"
        or report["registration"] != sha(registration)
        or seq != plan["order"]
        or len(seq) != 80
        or len(set(map(tuple, seq))) != 80
    ):
        raise ValueError("incomplete or different study")
    output.mkdir()
    tasks = cases()
    rows = []
    totals = defaultdict(Counter)
    for (name, rep, arm), r in zip(seq, report["attempts"], strict=True):
        key = f"{name}-{rep}-{arm}"
        entry = r["observation"]
        if entry != read(behavior.parent / key / "observation.json") or entry[
            "transcript"
        ] != sha(behavior.parent / key / "behavior.log"):
            raise ValueError("different behavioral observation")
        result, log = replay(root / key, tasks[name], entry)
        dest = output / (key + ".log")
        dest.write_bytes(log)
        rows.append(
            {
                "order": [name, rep, arm],
                "delta": entry["delta"],
                "log": sha(dest),
                **result,
            }
        )
        totals[arm].update(
            submissions=1,
            passed=int(result["tests"] is not None),
            bytecode_in_delta=int(result["bytecode_files"] > 0),
            tests=result["tests"] or 0,
        )
    save(
        output / "summary.json",
        {
            "scope": "Documented unittest command on a clean copy with cached bytecode excluded. Does not establish assertions, coverage or truthful claims.",
            "behavior": sha(behavior),
            "registration": sha(registration),
            "driver": sha(Path(__file__)),
            "checker": sha(PROBE),
            "totals": totals,
            "rows": rows,
        },
    )
    print(dict(totals))


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "registration", "behavior", "output"):
        cli.add_argument(arg, type=Path)
    review(**vars(cli.parse_args()))
