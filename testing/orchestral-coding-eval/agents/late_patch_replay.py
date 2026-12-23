"""Prepare independent file-by-file reference results for entire rejected D17-D20 batches."""

import argparse
import os
import tempfile
from collections import Counter
from pathlib import Path

from action_trace import load
from exercise_receipts import delivered, read
from exercises import practice, save, sha, snapshot
from long_progress import snapshots
from patch_context_replay import (
    advance,
    digest,
    formatted,
    hunks,
    parts,
    positions,
    rejected,
    update,
)
from practice_review import delta
from public_replay import schedule
from score import calls_in_order
from session import regular_file


def expected(source, body):
    # Preserve sequential semantics for the non-context files in a larger batch.
    edits = hunks(body)
    if any(a == b for a, b in edits):
        if any(a == b and not any(line.strip() for line in a) for a, b in edits):
            return None
        return update(source, body, replay=True)
    lines = source.removesuffix("\n").split("\n") if source else []
    for a, b in edits:
        found = list(positions(lines, a, 0))
        if len(found) != 1:
            return None
        start = found[0]
        lines[start : start + len(a)] = b
    result = "\n".join(lines) + ("\n" if lines and source.endswith("\n") else "")
    return result if result != source else None


def example(action, sources, name, rep, turn):
    text = action.args["patch"]
    batch = parts(text)
    before = {}
    after = {}
    for key, (op, body) in batch.items():
        if op != "Update" or not isinstance(sources[key], str):
            raise ValueError("unexpected file operation")
        before[key] = sources[key]
        after[key] = expected(sources[key], body)
    return {
        "task": name,
        "repeat": rep,
        "turn": turn,
        "request": action.start,
        "patch": text,
        "input": before,
        "expected": after if all(v is not None for v in after.values()) else None,
    }


def initial_file(root, key):
    path = root / key
    if path.resolve() != path or not path.is_relative_to(root):
        raise ValueError("unexpected source link")
    return path.read_bytes().decode() if path.exists() else None


def checkpoint_file(root, folder, changes, key):
    if key not in changes:
        return initial_file(root, key)
    blob = changes[key]["sha256"]
    if len(blob) != 64 or set(blob) - set("0123456789abcdef"):
        raise ValueError("unexpected checkpoint digest")
    text = regular_file(folder / "meter/milestones" / blob).decode()
    if digest(text) != blob:
        raise ValueError("changed pre-edit checkpoint")
    return text


def long_cases(root, folder, actions, order, result, *, select=rejected):
    rows = calls_in_order(folder / "meter/turn-1.jsonl")
    name, rep, _ = order
    observations = snapshots(
        rows, actions, interrupted=not delivered(folder, practice.TASKS[name], result)
    )
    for index, action in enumerate(actions):
        if not select(action):
            continue
        before = observations[max(n for n in observations if n <= index)]
        after = observations[min(n for n in observations if n > index)]
        batch = parts(action.args["patch"])
        if any(before.get(k) != after.get(k) for k in batch):
            raise ValueError("file also changed within rejected batch")
        current = {key: checkpoint_file(root, folder, before, key) for key in batch}
        yield example(action, current, name, rep, 1)


def text_at(root, changes, key):
    if key not in changes:
        return initial_file(root, key)
    return changes[key]["text"]


def multi_cases(root, folder, actions, order, turn, *, select=rejected):
    name, rep, _ = order
    previous = delta(folder / f"turn-{turn - 1}") if turn > 1 else {}
    final = delta(folder / f"turn-{turn}")
    keys = {k for a in actions if select(a) for k in parts(a.args["patch"])}
    current = {k: text_at(root, previous, k) for k in sorted(keys)}
    for action in actions:
        if select(action):
            yield example(action, current, name, rep, turn)
        if action.error:
            continue
        if action.tool == "exec_command":
            # Re-run only our fixed sandboxed formatter, never the archived command.
            cmd = action.args["cmd"].partition("&&")[0].strip()
            for key, source in current.items():
                if key.endswith(".rs") and cmd in (
                    "cargo fmt --all",
                    "cargo fmt -p orchestral-coding-eval",
                    "cargo fmt --manifest-path testing/orchestral-coding-eval/Cargo.toml",
                    f"rustfmt --edition 2021 {key}",
                ):
                    current[key] = formatted(source)
        if action.tool == "file_read" and (key := action.args["path"]) in current:
            result = action.result
            if "content" in result and not result.get("truncated_line_numbers"):
                lines = current[key].splitlines(keepends=True)
                if (
                    "".join(lines[result["start_line"] - 1 : result["end_line"]])
                    != result["content"]
                ):
                    raise ValueError("mismatched snapshot read")
        if action.tool in {"apply_patch", "file_edit", "file_write"}:
            for change in action.result["changes"]:
                key = change["path"]
                if key in current:
                    current[key] = advance(current[key], key, action)
                    if (
                        not isinstance(current[key], str)
                        or len(current[key].encode()) != change["bytes"]
                    ):
                        raise ValueError("unconfirmed mutation")
    if any(current[k] != text_at(root, final, k) for k in keys):
        raise ValueError(f"mismatched final snapshot {name} {rep} {turn}")


def report_row(row):
    return {
        **{k: row[k] for k in ("task", "repeat", "turn", "request")},
        "patch": digest(row["patch"]),
        "inputs": [digest(v) for v in row["input"].values()],
        "expected": [digest(v) for v in row["expected"].values()]
        if row["expected"]
        else None,
    }


def collect(root, registration, continuation, collection, output):
    output.mkdir()
    campaign = read(collection)
    if campaign["registration"] != sha(registration) or campaign["continuation"] != sha(
        continuation
    ):
        raise ValueError("different campaign")
    index = {tuple(row["order"]): row["result"] for row in campaign["rows"]}
    rows = []
    counts = Counter()
    for name in ("D17", "D18", "D19", "D20"):
        task = practice.TASKS[name]
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve() / "workspace"
            practice.prepare(task, base)
            initial = snapshot(base)[0]
            for order, folder, result in schedule(
                root, registration, continuation, name
            ):
                if order[2] != "orch":
                    continue
                if (
                    read(folder / "initial.json") != initial
                    or sha(folder / "result.json") != index[tuple(order)]
                ):
                    raise ValueError("different observation")
                counts["attempts"] += 1
                for turn in range(1, len(result["turns"]) + 1):
                    acts = load(folder, "orch", turn)
                    counts["turns"] += 1
                    counts["patches"] += sum(a.tool == "apply_patch" for a in acts)
                    counts["rejected_context"] += sum(rejected(a) for a in acts)
                    if name in ("D17", "D18"):
                        rows.extend(long_cases(base, folder, acts, order, result))
                    else:
                        rows.extend(multi_cases(base, folder, acts, order, turn))
    if len(rows) != counts["rejected_context"] or counts["attempts"] != 20:
        raise ValueError("incomplete update selection")
    save(output / "inputs.json", rows)
    save(
        output / "reference.json",
        {
            "scope": "Reference outputs only. D17/18 use recorded batch checkpoints; D19/20 use snapshots, file reads and observed edits. Each invalid placement rejects the entire batch.",
            "driver": sha(Path(__file__)),
            "collection": sha(collection),
            "inputs": sha(output / "inputs.json"),
            "counts": counts,
            "batches": [report_row(row) for row in rows],
        },
    )
    print(counts, sum(row["expected"] is not None for row in rows))


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "continuation", "collection", "output"):
        cli.add_argument(name, type=Path)
    collect(**vars(cli.parse_args()))
