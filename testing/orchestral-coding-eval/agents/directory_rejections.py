"""Inspect public D directory errors and patch rejections, without executing any command."""

import argparse
import re
from collections import Counter
from itertools import groupby
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercises import save, sha

EDITS = {"apply_patch", "file_edit", "file_write"}


def next_batch(actions, start, tools):
    later = (a for a in actions if a.start > start)
    for _, group in groupby(later, key=lambda a: a.start):
        candidates = [a for a in group if a.tool in tools]
        if candidates:
            return candidates
    return []


def diagnose(actions, commands, patches):
    roots = {
        a.result["workspace"]
        for a in actions
        if a.tool in {"file_read", "text_search"}
        and a.error is False
        and a.result.get("workspace")
    }
    for a in actions:
        if a.tool not in {"exec_command", "apply_patch"}:
            continue
        if a.error is None:
            raise ValueError("missing outcome")
        code = a.result["code"] if a.error else None
        if a.tool == "exec_command":
            w = a.args.get("workdir")
            if "workdir" not in a.args:
                category = "omitted"
            elif len(roots) != 1:
                category = "unresolved"
            elif w in roots:
                category = "exact"
            else:
                category = "other"
            commands[category] += 1
            if code != "exec_workdir_invalid":
                continue
            following = next_batch(actions, a.start, {"exec_command"})
            row = {
                "kind": "invalid_directory",
                "selection": category,
                "next_commands": len(following),
            }
            if len(following) == 1:
                b = following[0]
                row.update(
                    same_command=a.args["cmd"] == b.args["cmd"],
                    changed_directory=w != b.args.get("workdir"),
                    omitted="workdir" not in b.args,
                    exit_zero=b.error is False and b.result.get("exit_code") == 0,
                )
        else:
            if code != "patch_conflict":
                patches[code or "accepted"] += 1
                continue
            msg = a.result["message"]
            if "did not match the current file" not in msg:
                patches[
                    "ambiguous"
                    if "matched more than one location" in msg
                    else "other_conflict"
                ] += 1
                continue
            patches["no_match"] += 1
            following = next_batch(actions, a.start, EDITS)
            row = {"kind": "no_match", "next_edits": len(following)}
            if following:
                stop = following[0].start
                target = re.fullmatch(
                    r"'(.+)': update hunk [0-9]+ did not match the current file", msg
                )
                if target:
                    path = target[1]
                    row.update(
                        same_file_reads=sum(
                            b.tool == "file_read"
                            and b.error is False
                            and b.args.get("path") == path
                            for b in actions
                            if a.start < b.start < stop
                        ),
                        same_file_changed=any(
                            change["path"] == path
                            for b in following
                            if b.error is False
                            for change in b.result.get("changes", [])
                        ),
                    )
                row.update(
                    intervening_batches=len(
                        {b.start for b in actions if a.start < b.start < stop}
                    ),
                    next_edits_accepted=all(b.error is False for b in following),
                )
        yield {"at": a.start, **row}


def report(root, collection):
    index = [r for r in read(collection)["rows"] if r["order"][2] == "orch"]
    expected = {(f"D{i:02d}", j, "orch") for i in range(1, 21) for j in range(1, 6)}
    if len(index) != len(expected) or {tuple(r["order"]) for r in index} != expected:
        raise ValueError("incomplete public D panel")
    commands, patches = Counter(), Counter()
    bases = [root, root.with_name(root.name + "-suffix")]
    rows = []
    turns = 0
    for r in index:
        key = "-".join(map(str, r["order"]))
        (folder,) = [base / key for base in bases if (base / key).exists()]
        receipt = folder / "result.json"
        if sha(receipt) != r["result"] or len(read(receipt)["turns"]) != r["turns"]:
            raise ValueError("changed attempt or missing turns")
        for turn in range(1, r["turns"] + 1):
            turns += 1
            actions = load(folder, "orch", turn)
            for event in diagnose(actions, commands, patches):
                rows.append({"order": r["order"], "turn": turn, **event})
    return {
        "scope": "Public D Orch only. Workspace equality uses the entire turn. The next relevant batch may concern another task or file. No success or causal inference.",
        "collection": sha(collection),
        "driver": sha(Path(__file__)),
        "attempts": len(index),
        "turns": turns,
        "commands": commands,
        "patches": patches,
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "collection", "output"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("output already exists")
    save(args.output, report(args.root, args.collection))
