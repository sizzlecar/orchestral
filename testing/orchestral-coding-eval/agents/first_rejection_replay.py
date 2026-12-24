"""Isolate the first failed edit batches on matched public turns. Do not run trace commands."""

import argparse
import os
import re
import tempfile
from collections import Counter
from pathlib import Path

from action_trace import EDITS, load
from add_replay import decode_adds
from edit_request_history import COLLECTION, public_attempts
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from late_patch_replay import initial_file, long_cases, multi_cases
from patch_context_replay import digest, parts, reconstruct, update
from response_rounds import matched
from score import calls_in_order


def rejected_first(root, registration):
    for order, folder, turns, _ in public_attempts(root, registration):
        if order[2] != "orch":
            continue
        for turn in range(1, turns + 1):
            actions = load(folder, "orch", turn)
            records = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
            try:
                requests = list(matched(records, actions))
            except (KeyError, ValueError) as exc:
                yield order, folder, turn, None, None, str(exc)
                continue
            for step, (_, _, batch) in enumerate(requests, 1):
                edits = [a for a in batch if a.tool in EDITS]
                if edits:
                    if any(a.error for a in edits):
                        (action,) = edits
                        if action.tool != "apply_patch":
                            raise ValueError("different tool")
                        yield order, folder, turn, actions, step, action
                    break


def isolate(root, order, folder, turn, actions, action):
    patch = action.args["patch"]
    code = action.result["code"]
    name = order[0]
    if code == "patch_parent_missing":
        files = decode_adds(patch)
        if any(initial_file(root, k) is not None for k in files):
            raise ValueError("expected a new file")
        if not any(not (root / k).parent.exists() for k in files):
            raise ValueError("expected missing parent")
        return "add", {"files": files, "patch": patch}
    if re.search(r"(?m)^\*\*\* (Update|Add) File: /", patch):
        # Keep absolute arguments untouched. Reconstruct only local, relative
        # before-images for the no-change check, never follow archived paths.
        old = {}
        for op, path in re.findall(r"(?m)^\*\*\* (Update|Add) File: (.+)$", patch):
            if not path.startswith("/") or path.count("/workspace/") != 1:
                raise ValueError("unexpected absolute path")
            key = path.partition("/workspace/")[2]
            text = initial_file(root, key)
            if op == "Update" and text is not None:
                old[key] = text
            elif op != "Add" or text is not None:
                raise ValueError("unexpected target")
        if not old or code != "patch_invalid":
            raise ValueError("missing control")
        return "absolute", {"patch": patch, "input": old, "expected": None}

    def select(a):
        return a is action

    if name in ("D17", "D18"):
        (row,) = long_cases(
            root, folder, actions, order, read(folder / "result.json"), select=select
        )
    elif name in ("D19", "D20"):
        (row,) = multi_cases(root, folder, actions, order, turn, select=select)
    else:
        (key,) = parts(patch)
        cases, _ = reconstruct(root, folder, actions, key)
        (case,) = [
            c
            for c in cases
            if c["request"] == action.start and c["original"] == digest(patch)
        ]
        row = {
            "patch": patch,
            "input": {key: case["input"]},
            "expected": {key: case["expected"]}
            if case["expected"] is not None
            else None,
        }
    if row["patch"] != patch:
        raise ValueError("different patch")
    if row["expected"] is None:
        placements = [
            update(row["input"][k], body, replay=True)
            for k, (_, body) in parts(patch).items()
        ]
        if all(x is not None for x in placements):
            raise ValueError("review unique placements")
    return "update", row


def collect(root, registration, history, output):
    report = read(history)
    if report["collection"] != sha(COLLECTION):
        raise ValueError("different collection")
    adds, updates, summary, excluded = [], [], [], []
    with tempfile.TemporaryDirectory() as tmp:
        last = None
        for order, folder, turn, actions, step, action in rejected_first(
            root, registration
        ):
            if actions is None:
                excluded.append([*order, turn, action])
                continue
            if order[0] != last:
                last = order[0]
                base = Path(tmp).resolve() / last
                practice.prepare(practice.TASKS[last], base)
                seed = snapshot(base)[0]
            if read(folder / "initial.json") != seed:
                raise ValueError("wrong seed")
            kind, row = isolate(base, order, folder, turn, actions, action)
            (adds if kind == "add" else updates).append(row)
            summary.append(
                {
                    "order": order,
                    "turn": turn,
                    "step": step,
                    "error": action.result["code"],
                    "kind": kind,
                    "patch": digest(row["patch"]),
                    "inputs": sorted(digest(v) for v in row.get("input", {}).values()),
                    "expected": sorted(
                        digest(v)
                        for v in (
                            row.get("files") or row.get("expected") or {}
                        ).values()
                    )
                    or None,
                }
            )
    if (
        excluded != report["D"]["excluded"]
        or len(summary) != report["D"]["total"]["orch"]["first_with_error"]
    ):
        raise ValueError("different selection")
    output.mkdir()
    save(output / "adds.json", adds)
    save(output / "updates.json", updates)
    save(
        output / "report.json",
        {
            "scope": "First dedicated edit requests with an error among matched public D Orch turns. Reconstructed inputs for current tool replay. Recorded commands never executed. Independent exact placements, no semantic grading or inference about additional requests.",
            "driver": sha(Path(__file__)),
            "history": sha(history),
            "adds": sha(output / "adds.json"),
            "updates": sha(output / "updates.json"),
            "outcomes": Counter(
                i["kind"] + ("_apply" if i["expected"] else "_reject") for i in summary
            ),
            "rows": summary,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "history", "output"):
        parser.add_argument(key, type=Path)
    collect(**vars(parser.parse_args()))
