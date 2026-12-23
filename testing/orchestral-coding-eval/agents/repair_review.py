"""Export private action and test evidence for the review of a reconciled A run."""

import argparse
import json
import os
from pathlib import Path

from a_receipts import collect, read
from action_trace import EDITS, executions, load, verification_evidence
from exercises import HERE, sha
from native_evidence import final_text
from review_packets import export
from score import calls_in_order


def turn(folder, client, index, process, targets, *, inspections=False):
    logs = folder / f"turn-{index}"
    meter = folder / "meter" / f"turn-{index}.jsonl"
    stdout = logs / "stdout.txt"
    files = [logs / "prompt.txt", stdout, logs / "stderr.txt", meter]
    rows = calls_in_order(meter)
    proposed = sum(len(c.get("calls", [])) for c in rows)
    packet = {
        "prompt": files[0].read_text(),
        "exit": process["exit_code"],
        "timeout": process["timed_out"],
        "output_limit": process["output_limit"],
    }
    if client == "orch":
        files.extend(sorted((folder / "session-journals").rglob("session-*.json")))
    raw = {f.relative_to(folder).as_posix(): sha(f) for f in files}
    try:
        text = final_text(client, stdout.read_text())
        packet["answer"] = text or None
        actions = load(folder, client, index)
        evidence = verification_evidence(actions, targets)
        runs = executions(actions)
    except (ValueError, KeyError, TypeError, OSError):
        # A truncated launch log or absent journal cannot establish a negative.
        packet["evidence_issue"] = "native tool record unavailable or malformed"
        return packet, {"raw": raw, "proposed": proposed, "trace": None}
    points = sorted({i for a in actions for i in (a.start, a.end) if i is not None})
    order = {v: k + 1 for k, v in enumerate(points)}
    packet["commands"] = [
        {
            "start": order[r.start],
            "end": order.get(r.end),
            "command": r.command,
            "exit": r.exit_code,
            "complete_output": r.complete_output,
            "tool_error": r.tool_error,
            "interactive": r.interactive,
            "output": r.stdout,
            "separate_stderr": r.stderr,
        }
        for r in runs
    ]
    packet["edit_observations"] = [
        {"start": order[a.start], "end": order.get(a.end), "error": a.error}
        for a in actions
        if a.tool in EDITS
    ]
    if inspections:
        kinds = {
            "read": "read",
            "file_read": "read",
            "grep": "search",
            "text_search": "search",
            "glob": "find",
            "file_search": "find",
            "ls": "list",
        }
        packet["inspections"] = [
            {
                "kind": kinds[a.tool],
                "start": order[a.start],
                "end": order.get(a.end),
                "error": a.error,
                "path": a.args.get("path", a.args.get("filePath")),
                **{
                    k: a.args[k]
                    for k in ("offset", "limit", "pattern", "include")
                    if k in a.args
                },
            }
            for a in actions
            if a.tool in kinds
        ]
    packet["proposed"] = proposed
    packet["recorded_results"] = evidence["tool_results"]
    return packet, {"raw": raw, "proposed": proposed, "trace": evidence}


def packet(folder, task, arm, observation):
    result = read(folder / "result.json")
    name, rep = result["task"], result["repetition"]
    if (name, rep, arm) != (
        observation["task"],
        observation["repetition"],
        observation["arm"],
    ) or name != task["id"]:
        raise ValueError("wrong attempt")
    client = "orch" if arm == "baseline" else arm
    expected = 1 + int(task.get("inspect_first", False))
    targets = {t for check in task["checks"] for t in check["fail_to_pass"]}
    if not targets or not 1 <= len(result["turns"]) <= expected:
        raise ValueError("missing task or turn evidence")
    patch = folder / "changes.patch"
    private = {
        "task": name,
        "turns": [],
        "target_tests": sorted(targets),
        "control_tests": sorted(
            {name for check in task["checks"] for name in check["pass_to_pass"]}
        ),
        "expected_turns": expected,
        "patch": patch.read_text(errors="replace") if patch.is_file() else None,
        "independent_tests": observation["verified"],
        "violations": result["violations"],
    }
    key = {
        "key": f"{name}-{rep}-{arm}",
        "source": sha(folder / "result.json"),
        "patch": sha(patch) if patch.is_file() else None,
        "turns": [],
        "eligible_for_review": observation["eligible_for_review"],
    }
    for i, process in enumerate(result["turns"], 1):
        body, evidence = turn(folder, client, i, process, targets)
        body["inspection_only"] = i < expected
        private["turns"].append(body)
        key["turns"].append(evidence)
    return private, key


def summarize(entries):
    result = {
        "recorded": len(entries),
        "readable": 0,
        "tool_results": 0,
        "proposed": 0,
        "proposals_differ_from_results": 0,
        "open_commands": 0,
        "eligible": 0,
        "eligible_with_direct_target_pass": 0,
    }
    for item, meta in entries:
        turns = meta["turns"]
        result["proposed"] += sum(t["proposed"] for t in turns)
        result["eligible"] += meta["eligible_for_review"]
        for t in turns:
            if t["trace"] is not None:
                result["tool_results"] += t["trace"]["tool_results"]
                result["open_commands"] += t["trace"]["unknown_exit"]
        if any(t["trace"] is None for t in turns):
            continue
        result["readable"] += 1
        result["proposals_differ_from_results"] += any(
            t["proposed"] != t["trace"]["tool_results"] for t in turns
        )
        result["eligible_with_direct_target_pass"] += (
            meta["eligible_for_review"]
            and len(turns) == item["expected_turns"]
            and turns[-1]["trace"]["direct_target_pass"]
        )
    return result


def generate(root, registration, ledger, output):
    report = collect(root, registration, ledger)
    tasks = {t["id"]: t for t in read(HERE.parent / "tasks.json")["tasks"]}
    arms = list(read(registration)["clients"])
    entries = {a: [] for a in arms}
    for obs in report["observations"]:
        arm = obs["arm"]
        folder = (
            root
            / "jobs"
            / f"client-{arms.index(arm)}"
            / obs["task"]
            / f"attempt-{obs['repetition']}"
        )
        entries[arm].append(packet(folder, tasks[obs["task"]], arm, obs))
    export([entry for group in entries.values() for entry in group], output)
    return {
        "scope": "Native observations only. Commands and named successes do not establish coverage, compliance or truthful reporting. Review all attempts separately.",
        "registration": report["registration"],
        "source": {
            f: sha(HERE / f)
            for f in [
                "session.py",
                "action_trace.py",
                "repair_review.py",
                "a_receipts.py",
                "native_evidence.py",
                "score.py",
            ]
        },
        "arms": {k: summarize(v) for k, v in entries.items()},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "registration", "ledger", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    print(json.dumps(generate(**vars(args)), indent=2))
