"""Rebuild each completed greenfield submission and score isolated behavioral probes."""

import argparse
import json
import os
import tempfile
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercises import HERE, practice, save, sha, snapshot
from greenfield_cases import cases
from holdout_checks import overlay
from practice_checks import run_probe
from study_receipts import collect, compare


def probe(folder, task, target):
    name = task["id"]
    checks = (
        practice.HERE if name in ("D05", "D06")
        else HERE.parent / "development/greenfield"
    )
    turn = folder / "turn-1"
    with tempfile.TemporaryDirectory() as tmp:
        scratch = Path(tmp).resolve()
        root = scratch / "workspace"
        practice.prepare(task, root)
        if snapshot(root)[0] != read(folder / "initial.json"):
            raise ValueError("unexpected initial snapshot")
        overlay(root, turn)
        result, log = run_probe(name, root, scratch, checks=checks)
    target.mkdir()
    (target / "probe.log").write_bytes(log)
    if result["timeout"] or result["exit"] < 0:
        raise ValueError("unresolved independent probe")
    result.update(
        probe=sha(checks / "check.py"),
        transcript=sha(target / "probe.log"),
        delta=sha(turn / "delta.json"),
    )
    save(target / "probe.json", result)
    return result


def review(root, ledger, registration, target):
    design = read(root / "plan.json")
    if (
        design["panel"] != "greenfield"
        or {k: v for k, v in design.items() if k not in ("started", "config")}
        != read(registration)
    ):
        raise ValueError("not the registered development panel")
    receipts = collect(root, ledger)
    if receipts["missing"] or receipts["requests_recorded"] > design["max_requests"]:
        raise ValueError("incomplete evidence or excess usage")
    target.mkdir()
    tasks = cases()
    qualified = []
    previous = 0
    for row in receipts["attempts"]:
        name, rep, arm = row["task"], row["repetition"], row["arm"]
        folder = root / f"{name}-{rep}-{arm}"
        window = read(folder / "window.json")
        if (
            window["order"] != [name, rep, arm]
            or not previous <= window["start_ns"] < window["end_ns"]
            or len(window["load"]) != 3 or len(window["load_end"]) != 3
        ):
            raise ValueError("invalid local trial window")
        previous = window["end_ns"]
        if qualified:
            if previous - start > design["wall_seconds"] * 10**9:
                raise ValueError("overall deadline exceeded")
        else:
            start = window["start_ns"]
        if arm in ("orch", "baseline"):
            actions = load(folder, "orch", 1)
            row["missing_parent_rejections"] = sum(
                a.tool == "apply_patch" and a.error is True
                and a.result.get("code") == "patch_parent_missing"
                for a in actions
            )
        row["window"] = window
        result = probe(folder, tasks[name], target / folder.name)
        row["observation"] = result
        passed = row["delivered"] and result["behavior"]
        row["delivered_and_behavior"] = passed
        qualified.append({**row, "delivered": passed})
    receipts["registration"] = sha(registration)
    receipts["scope"] = (
        "Development only. The primary comparison counts deliveries passing independent "
        "behavioral probes. Content, scope, verification and constraint review still required. "
        "Latency samples below 40 are descriptive."
    )
    receipts["primary_comparison"] = compare(qualified, tasks)
    save(target / "report.json", receipts)
    return receipts["primary_comparison"]


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "ledger", "registration", "new_directory"):
        parser.add_argument(name, type=Path)
    a = parser.parse_args()
    print(json.dumps(review(a.root, a.ledger, a.registration, a.new_directory), indent=2))
