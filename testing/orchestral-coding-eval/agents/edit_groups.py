"""Replay consecutive same-file edits from public D without dispatching recorded commands."""

import argparse
import os
import tempfile
from collections import Counter
from itertools import groupby
from pathlib import Path

from action_trace import load
from d_packets import bound_rows
from exercise_receipts import delivered, read
from exercises import practice, save, sha, snapshot
from late_patch_replay import checkpoint_file, text_at
from long_progress import snapshots
from patch_context_replay import advance, formatted
from practice_review import delta
from public_replay import schedule
from score import calls_in_order


def replacements(args):
    return args.get(
        "edits", [{"old_text": args.get("old_text"), "new_text": args.get("new_text")}]
    )


def atomic(source, edits):
    spans = []
    for edit in edits:
        old = edit["old_text"]
        if not old:
            raise ValueError("empty original")
        start = source.find(old)
        if start < 0:
            return None, "missing"
        if source.find(old, start + 1) >= 0:
            return None, "ambiguous"
        spans.append((start, start + len(old), edit["new_text"]))
    cursor = 0
    out = []
    for start, end, new in sorted(spans):
        if start < cursor:
            return None, "overlap"
        out.extend([source[cursor:start], new])
        cursor = end
    return "".join([*out, source[cursor:]]), "unique"


def groups(actions):
    counts = Counter(a.start for a in actions)

    def target(i):
        a = actions[i]
        if a.tool == "file_edit" and a.error is False and counts[a.start] == 1:
            return (a.args.get("workspace"), a.args["path"])
        return None

    for key, items in groupby(range(len(actions)), target):
        indices = list(items)
        if key and len(indices) >= 2:
            yield key[1], indices[0], indices[-1] + 1


def reconstruct(root, folder, turn, actions, key):
    prior = delta(folder / f"turn-{turn - 1}") if turn > 1 else {}
    source = text_at(root, prior, key)
    versions = {0: source}
    for i, a in enumerate(actions, 1):
        if a.error:
            if a.result.get("code") not in {
                "patch_invalid",
                "patch_conflict",
                "input_schema_violation",
                "run_restricted",
                "approval_denied",
                "workspace_path_unavailable",
            }:
                raise ValueError("unknown side effects after failure")
            versions[i] = source
            continue
        if a.tool == "exec_command" and key.endswith(".rs") and source is not None:
            cmd = a.args["cmd"].partition("&&")[0].strip()
            if cmd in {"cargo fmt --all", f"rustfmt --edition 2021 {key}"}:
                source = formatted(source)
        if a.tool == "file_read" and a.args["path"] == key:
            r = a.result
            if "content" in r and not r.get("truncated_line_numbers"):
                lines = source.splitlines(keepends=True)
                if "".join(lines[r["start_line"] - 1 : r["end_line"]]) != r["content"]:
                    raise ValueError("unaccounted read")
        if a.tool in {"apply_patch", "file_edit", "file_write"}:
            for change in a.result["changes"]:
                if change["path"] != key:
                    continue
                if a.tool == "file_write" and a.args["mode"] == "replace":
                    source = a.args["content"]
                elif a.tool == "file_edit":
                    source, _ = atomic(source, replacements(a.args))
                else:
                    source = advance(source, key, a)
                if source is None or len(source.encode()) != change["bytes"]:
                    raise ValueError("unaccounted edit")
        versions[i] = source
    if source != text_at(root, delta(folder / f"turn-{turn}"), key):
        raise ValueError("unaccounted final bytes")
    return versions


def compare(actions, start, end, versions):
    edits = []
    calls = []
    for i in range(start, end):
        a = actions[i]
        current = replacements(a.args)
        check, _ = atomic(versions[i], current)
        if check is None or check != versions[i + 1]:
            raise ValueError("intermediate file mismatch")
        calls.append(
            {k: v for k, v in a.args.items() if k not in ("path", "workspace")}
        )
        edits.extend(current)
    result, status = atomic(versions[start], edits)
    if result is not None:
        status = "identical" if result == versions[end] else "different"
    return {
        "before": versions[start],
        "calls": calls,
        "edits": edits,
        "sequential": versions[end],
        "status": status,
    }


def collect(root, registration, continuation, collection, output):
    catalog = bound_rows(collection, registration, continuation)
    private = []
    records = []
    for name in practice.TASKS:
        task = practice.TASKS[name]
        with tempfile.TemporaryDirectory(prefix="edit-inspection-") as tmp:
            initial = Path(tmp).resolve() / "repo"
            for order, folder, result in schedule(
                root, registration, continuation, name
            ):
                if order[2] != "orch":
                    continue
                receipt = catalog.pop(tuple(order))
                if (
                    sha(folder / "result.json") != receipt["result"]
                    or len(result["turns"]) != receipt["turns"]
                ):
                    raise ValueError("changed submission")
                for turn in range(1, receipt["turns"] + 1):
                    actions = load(folder, "orch", turn)
                    blocks = list(groups(actions))
                    if not blocks:
                        continue
                    if not initial.exists():
                        practice.prepare(task, initial)
                    if snapshot(initial)[0] != read(folder / "initial.json"):
                        raise ValueError("unexpected starting tree")
                    print(name, order[1], turn, flush=True)
                    long = name in ("D17", "D18")
                    if long:
                        calls = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
                        points = snapshots(
                            calls,
                            actions,
                            interrupted=not delivered(folder, task, result),
                        )
                    cache = {}
                    for key, start, end in blocks:
                        if long:
                            versions = {
                                i: checkpoint_file(initial, folder, points[i], key)
                                for i in range(start, end + 1)
                            }
                        else:
                            if key not in cache:
                                cache[key] = reconstruct(
                                    initial, folder, turn, actions, key
                                )
                            versions = cache[key]
                        # Count whole runs only. Overlapping pairs are not independent opportunities.
                        outcome = compare(actions, start, end, versions)
                        private.append(outcome)
                        records.append(
                            {
                                "order": order,
                                "turn": turn,
                                "first_action": start + 1,
                                "actions": end - start,
                                "source": "snapshot" if long else "reconstruction",
                                "replacements": len(outcome["edits"]),
                                "status": outcome["status"],
                            }
                        )
    output.mkdir()
    save(output / "inputs.json", private)
    return {
        "scope": "Orch public D. Single-operation batches, same path and workspace. Mechanical equivalence only. No savings or user intent inferred.",
        "driver": sha(Path(__file__)),
        "collection": sha(collection),
        "private": sha(output / "inputs.json"),
        "status": Counter(r["status"] for r in records),
        "records": records,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "continuation", "collection", "output"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    save(args.output / "report.json", collect(**vars(args)))
