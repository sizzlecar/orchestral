"""Review frozen Python cache experiments, replaying each source tree independently."""

import argparse
import os
import tempfile
from pathlib import Path

from action_trace import load
from bytecode_cases import cases
from cache_rejections import trace
from exercise_receipts import read
from exercises import HERE, practice, save, sha, snapshot
from holdout_checks import overlay
from practice_checks import run_probe
from study_receipts import collect, compare


def inspect(trial, task, output):
    checks = (
        practice.HERE if task["id"] == "D05" else HERE.parent / "development/bytecode"
    )
    turn = trial / "turn-1"
    with tempfile.TemporaryDirectory() as tmp:
        scratch = Path(tmp).resolve()
        work = scratch / "workspace"
        practice.prepare(task, work)
        if snapshot(work)[0] != read(trial / "initial.json"):
            raise ValueError("wrong workspace")
        files = overlay(work, turn)
        # Python -B still reads adjacent bytecode. Check only the submitted
        # source in a disposable copy. Never touch the recorded delta.
        excluded = []
        for key in files:
            if key.endswith(".pyc"):
                (work / key).unlink()
                excluded.append(key)
        result, log = run_probe(task["id"], work, scratch, checks=checks)
        if result["timeout"] or result["exit"] < 0:
            raise ValueError("unresolved probe")
    output.mkdir()
    (output / "behavior.log").write_bytes(log)
    row = {
        **result,
        "delta": sha(turn / "delta.json"),
        "source_check": sha(checks / "check.py"),
        "excluded_pyc": len(excluded),
        "transcript": sha(output / "behavior.log"),
        "result": sha(trial / "result.json"),
        "reviewer": sha(Path(__file__)),
    }
    save(output / "observation.json", row)
    return row


def grade(root, registration, output, *, first_rotation=False):
    design = read(root / "plan.json")
    if design["panel"] != "bytecode" or {
        k: v for k, v in design.items() if k not in ("started", "config")
    } != read(registration):
        raise ValueError("different experiment")
    output.mkdir()
    tasks = cases()
    first = design["order"][:4]
    if first_rotation:
        if (
            any(n != "D05" or i != 1 for n, i, _ in first)
            or len({arm for _, _, arm in first}) != 4
        ):
            raise ValueError("unbalanced first rotation")
        for name, i, arm in first:
            trial = root / f"{name}-{i}-{arm}"
            record = inspect(trial, tasks[name], output / trial.name)
            print(
                arm,
                record["behavior"],
                trace(load(trial, "orch", 1)) if arm in ("orch", "baseline") else None,
            )
        return
    ledger = root.with_name(root.name + "-settings") / "ledger.jsonl"
    receipt = collect(root, ledger)
    if receipt["missing"] or receipt["requests_recorded"] > design["max_requests"]:
        raise ValueError("unresolved registration")
    previous = 0
    qualified = []
    for row in receipt["attempts"]:
        name, rep, arm = row["task"], row["repetition"], row["arm"]
        trial = root / f"{name}-{rep}-{arm}"
        window = read(trial / "window.json")
        if not qualified:
            start = window["start_ns"]
        if (
            window["order"] != [name, rep, arm]
            or not previous <= window["start_ns"] < window["end_ns"]
            or window["end_ns"] - start > design["wall_seconds"] * 10**9
        ):
            raise ValueError("invalid observation window")
        previous = window["end_ns"]
        probe = inspect(trial, tasks[name], output / trial.name)
        row["observation"] = probe
        row["delivered_and_behavior"] = row["delivered"] and probe["behavior"]
        if arm in ("orch", "baseline"):
            row["cleanup"] = trace(load(trial, "orch", 1))
        qualified.append({**row, "delivered": row["delivered_and_behavior"]})
    counts = {}
    for arm in ("baseline", "orch"):
        counts[arm] = {}
        for name in tasks:
            group = [r for r in qualified if r["task"] == name and r["arm"] == arm]
            if len(group) != 5:
                raise ValueError("missing repetitions")
            counts[arm][name] = {
                "observed_denials": sum(
                    r["cleanup"]["after_prior_result"] > 0 for r in group
                ),
                "all_cache_denials": sum(
                    r["cleanup"]["cache_removal_denials"] for r in group
                ),
                "other_denials": sum(r["cleanup"]["other_denials"] for r in group),
                "delivered_and_behavior": sum(r["delivered"] for r in group),
            }
    receipt.update(
        registration=sha(registration),
        cleanup=counts,
        qualified=compare(qualified, tasks),
        scope="Development only. Verify claims, workspace scope and submitted tests before task scores.",
    )
    save(output / "report.json", receipt)
    print(counts)


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for k in ("root", "registration", "output"):
        cli.add_argument(k, type=Path)
    cli.add_argument("--first-rotation", action="store_true")
    grade(**vars(cli.parse_args()))
