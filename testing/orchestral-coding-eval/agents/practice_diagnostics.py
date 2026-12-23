"""Summarize one completed public single-turn panel and independent probes."""

import argparse
import json
import os
import shutil
import time
from pathlib import Path

from exercise_receipts import delivered, read
from exercise_stage import match_registration
from exercises import plan, practice, save, sha
from native import CLIENTS
from practice_checks import grade
from score import calls_in_order, quantile, tally


def phase(call):
    tools = set(call["calls"])
    if not tools:
        return "no_tool"
    if tools <= {"write_stdin"}:
        return "stdin_only"
    if tools & {"apply_patch", "file_write", "file_edit", "write", "edit"}:
        return "edit"
    return "other_tools"


def reasoning_tokens(calls):
    counts = [
        (r["usage"].get("output_tokens_details") or {}).get("reasoning_tokens")
        for r in calls
    ]
    return sum(counts) if all(type(n) is int for n in counts) else None


def breakdown(calls):
    # Model proposals only. A shell command can edit files or run tests.
    return {
        k: {
            "requests": len(group),
            "request_ms": sum(r["ms"] for r in group),
            "estimated_usd": round(sum(r["estimated_usd"] for r in group), 12),
            "output": sum(r["usage"]["output_tokens"] for r in group),
            "reasoning_in_output": reasoning_tokens(group),
        }
        for k in sorted(set(map(phase, calls)))
        if (group := [r for r in calls if phase(r) == k])
    }


def collect_probes(root, probes, task, order):
    # Only use completed rotations. Never write into the active campaign.
    if probes.resolve().is_relative_to(root.resolve()) or any(
        not (root / "-".join(map(str, row)) / "window.json").is_file()
        for _, row in order
    ):
        raise ValueError("need complete rotations and an independent output directory")
    probes.mkdir()
    rows = []
    for position, entry in order:
        key = "-".join(map(str, entry))
        source = root / key
        evidence = probes / key
        window = read(source / "window.json")
        result = read(source / "result.json")
        if (
            window["position"] != position
            or window["order"] != entry
            or (result["task"], result["client"]) != (entry[0], entry[2])
            or len(result["turns"]) != 1
            or result["usage"]["issues"]
        ):
            raise ValueError("inconsistent completed rotation")
        evidence.mkdir()
        for filename in ("result.json", "initial.json"):
            shutil.copyfile(source / filename, evidence / filename)
        shutil.copytree(source / "turn-1", evidence / "turn-1", symlinks=True)
        row = {
            "order": entry,
            "delivered": bool(delivered(source, task, result)),
            "result": sha(source / "result.json"),
            "delta": sha(source / "turn-1/delta.json"),
            "load": os.getloadavg(),
            "start": time.time(),
        }
        row["observation"] = grade(evidence)
        row["log"] = sha(evidence / "behavior.log")
        rows.append(row)
        save(probes / "observations.json", rows)


def panel(root, registration, probes, name, run=False):
    meta = read(root / "plan.json")
    reg = match_registration(meta, registration)
    task = practice.TASKS[name]
    order = [(i, v) for i, v in enumerate(meta["order"]) if v[0] == name]
    if (
        task["family"] not in {"greenfield", "test-writing", "performance"}
        or len(task["turns"]) != 1
        or meta["tasks"] != sha(practice.HERE / "tasks.json")
        or [tuple(v) for v in meta["order"]] != plan(list(practice.TASKS.values()), 5)
        or len(order) != 15
    ):
        raise ValueError("incomplete or different panel")
    if run:
        collect_probes(root, probes, task, order)
    rows = read(probes / "observations.json")
    if [r["order"] for r in rows] != [v for _, v in order]:
        raise ValueError("incomplete or reordered probes")
    data = {k: [] for k in CLIENTS}
    seen = set()
    for (i, entry), row in zip(order, rows, strict=True):
        _, _, client = entry
        key = "-".join(map(str, entry))
        source = root / key
        evidence = probes / key
        r = read(source / "result.json")
        window = read(source / "window.json")
        checked = read(evidence / "behavior.json")
        transcript = evidence / "behavior.log"
        meter = source / "meter"
        usage = tally(meter, 1, meta["campaign"]["model"], seen)
        if (
            r["client"] != client
            or r["task"] != name
            or len(r["turns"]) != 1
            or window["position"] != i
            or window["order"] != entry
            or sha(source / "result.json") != row["result"]
            or sha(evidence / "result.json") != row["result"]
            or sha(source / "initial.json") != sha(evidence / "initial.json")
            or sha(source / "turn-1/delta.json") != row["delta"]
            or sha(evidence / "turn-1/delta.json") != row["delta"]
            or sha(transcript) != row["log"]
            or checked != row["observation"]
            or checked["delta"] != row["delta"]
            or checked["probe"] != sha(practice.HERE / "check.py")
            or delivered(source, task, r) != row["delivered"]
            or usage != r["usage"]
            or usage["issues"]
        ):
            raise ValueError("inconsistent native or independent evidence")
        if checked["timeout"] or checked["behavior"] != (
            checked["exit"] == 0
            and transcript.read_bytes().splitlines()[-1:]
            == [f"{name} behavioral probe passed".encode()]
        ):
            raise ValueError("unresolved probe")
        calls = [
            c for c in calls_in_order(meter / "turn-1.jsonl") if "reserved_usd" in c
        ]
        data[client].append((row, r["turns"][0]["elapsed_ms"], usage, calls))
    arms = {}
    for client, items in data.items():
        calls = [c for *_, group in items for c in group]
        counts = [u["observed"] for _, _, u, _ in items]
        arms[client] = {
            "attempts": len(items),
            "delivered": sum(row["delivered"] for row, *_ in items),
            "behavior": sum(row["observation"]["behavior"] for row, *_ in items),
            "delivered_and_behavior": sum(
                row["delivered"] and row["observation"]["behavior"] for row, *_ in items
            ),
            "all_cli_median_ms": quantile([ms for _, ms, _, _ in items], 0.5),
            "all_cli_total_ms": sum(ms for _, ms, _, _ in items),
            "uncached": sum(u["uncached"] for _, _, u, _ in items),
            "tokens": {
                k: sum(u.get(k, 0) for u in counts)
                for k in (
                    "first_uncached",
                    "later_uncached",
                    "cached",
                    "cache_write",
                    "output",
                )
            },
            "reasoning_in_output": reasoning_tokens(calls),
            "estimated_usd": round(sum(u["usd"] for _, _, u, _ in items), 12),
            "proposals": breakdown(calls),
        }
    return {
        "scope": "Single public task, all attempts. Commands proposed by the model do not prove execution. Overlapping intervals are not additive. No content, constraint, timing or release verdict.",
        "task": name,
        "registration": reg,
        "private_probes": sha(probes / "observations.json"),
        "probe": sha(practice.HERE / "check.py"),
        "analysis": sha(Path(__file__)),
        "arms": arms,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--run",
        action="store_true",
        help="Run independent probes in a new directory first",
    )
    for name in ("root", "registration", "probes"):
        parser.add_argument(name, type=Path)
    parser.add_argument("task")
    a = parser.parse_args()
    print(
        json.dumps(
            panel(a.root.resolve(), a.registration, a.probes.resolve(), a.task, a.run),
            indent=2,
            allow_nan=False,
        )
    )
