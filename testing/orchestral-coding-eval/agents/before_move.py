"""Audit visible pre-edit sources in the historical public budget repair.

Usage from agents/: python3 -B before_move.py /path/to/roots > result.json
"""

import hashlib
import json
import re
import sys
from collections import Counter
from pathlib import Path

import budget_moved
from a_source_ranges import CATALOG, returned, seeded
from action_trace import load
from exercises import HERE, sha
from verification_paths import BASE, CROSS, calls_in_order, matched, read

INDEX = HERE.parent / "reports/2026-12-26-budget-moved.json"
EDIT = {"apply_patch", "edit", "file_edit"}
SOURCE = budget_moved.source
BLAME = re.compile(r"^\^?[a-f0-9]+ \([^\n]*? (\d+)\) (.*)$")


def window():
    catalog = read(CATALOG)
    assert catalog["base_commit"] == BASE
    (task,) = [task for task in catalog["tasks"] if task["id"] == CROSS]
    lines = seeded(task, BASE)[SOURCE].splitlines()
    target = lines[107:112]
    assert "String::from_utf8(bytes)" in target[0]
    assert target[-1].strip() == "remaining = self.config.max_bytes;"
    assert "\n".join(lines).count("\n".join(target)) == 1
    return target


def bodies(action, arm):
    """Keep independent text blocks separate. Never inspect arguments for matches."""
    data = action.result
    if action.error is not False or data.get("kind") == "artifact":
        return
    if action.tool == "text_search":
        for hit in data.get("matches", []):
            path = hit["path"] if isinstance(hit, dict) else hit[0]
            if path != SOURCE:
                continue
            rows = hit["rows"] if isinstance(hit, dict) else hit[1]
            for row in rows:
                if isinstance(row[-1], list):
                    code, before, after = row[-3:]
                    yield "\n".join([*before, code, *after])
                else:
                    yield row[-1]
    elif action.tool == "grep" and arm == "opencode":
        yield data.get("output") or ""
    elif action.tool == "read" and arm == "pi":
        for part in data["content"]:
            if part["type"] == "text":
                yield part["text"]
    else:
        text = returned(action, arm)
        if text:
            yield text


def classify(action, arm, target):
    # Exact five-line runs only, with optional verified git blame line labels.
    # A search returning only the two endpoints is not a full block.
    result = set()
    for text in bodies(action, arm):
        lines = text.splitlines()
        if any(line.endswith(target[0]) for line in lines):
            result.add("move")
        if any(line.endswith(target[-1]) for line in lines):
            result.add("reset")
        for start, line in enumerate(lines):
            if not line.endswith(target[0]):
                continue
            part = lines[start : start + len(target)]
            if part == target:
                if action.tool == "read" and arm == "opencode":
                    numbered = "\n".join(f"{n}: {s}" for n, s in enumerate(target, 108))
                    assert numbered in action.result["output"]
                result.add("full")
            elif len(part) == len(target) and all(
                (m := BLAME.fullmatch(s)) and int(m[1]) == n and m[2] == target[n - 108]
                for n, s in enumerate(part, 108)
            ):
                result.update(("full", "blame"))
    return sorted(result)


def inspect(folder, row, target):
    arm = row["arm"]
    missing = row["category"] == "missing_second_turn"
    out = {k: row[k] for k in ("manifest", "arm", "gap", "category", "binary")}
    hits = []
    edit = None
    discarded = Counter()
    evidence = hashlib.sha256()
    for turn in [1] if missing else [1, 2]:
        actions = load(folder, arm, turn, expand_artifacts=False)
        calls = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
        if missing:
            # Only record the observed first-turn prefix; there is no edit cutoff.
            end = next(j for j, c in enumerate(calls) if "calls" not in c)
            assert not any(c.get("calls") for c in calls[end:])
            calls = calls[:end]
        # A few attempts have missing data later. Require a matched prefix
        # through the editing request, even for this broader native sample.
        batches = matched(calls, actions)
        for step, (_, _, batch) in enumerate(batches, 1):
            edits = [a for a in batch if a.tool in EDIT and SOURCE in str(a.args)]
            if edits:
                assert turn == 2 and edits[0].error is False
                old, new = budget_moved.changed(edits[0])
                assert "remaining = self.config.max_bytes;" in old
                assert (budget_moved.bad in new) == row[
                    "first_plugin_edit_reads_after_move"
                ]
                edit = [turn, step]
                discarded["same_batch_tools"] += len(batch) - len(edits)
                break
            for k, action in enumerate(batch, 1):
                if action.result.get("kind") == "artifact":
                    discarded["artifact_references"] += 1
                if action.error:
                    discarded["errors"] += 1
                loc = [turn, step, k]
                evidence.update(
                    json.dumps(
                        [loc, action.tool, list(bodies(action, arm))],
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ).encode()
                )
                flags = classify(action, arm, target)
                if flags:
                    hits.append({"at": loc, "tool": action.tool, "flags": flags})
    assert (edit is None) == missing
    out.update(
        edit=edit,
        first_bad=row.get("first_plugin_edit_reads_after_move"),
        e0382=row.get("actual_e0382"),
        prior_bodies_sha256=evidence.hexdigest(),
        hits=hits,
        excluded=dict(discarded),
    )
    return out


def count(rows):
    return {
        "attempts": len(rows),
        "initial_moved_read": sum(r["first_bad"] for r in rows),
        "e0382": sum(r["e0382"] for r in rows),
    }


def summary(rows):
    def hits(r, turn=None, flag="full"):
        return [
            h
            for h in r["hits"]
            if (turn is None or h["at"][0] == turn) and flag in h["flags"]
        ]

    def group(arm):
        raw = [r for r in rows if r["arm"] == arm]
        valid = [r for r in raw if r["edit"] is not None]
        return {
            "records": len(raw),
            "missing_edit": len(raw) - len(valid),
            "missing_edit_with_first_turn_full": sum(
                r["edit"] is None and bool(hits(r, 1)) for r in raw
            ),
            "all": count(valid),
            "full_single_block": count([r for r in valid if hits(r)]),
            "first_full_request": Counter(
                f"{h['at'][0]}.{h['at'][1]}" for r in valid for h in hits(r)[:1]
            ),
            "full_by_turn_and_tool": Counter(
                f"{h['at'][0]}.{h['tool']}" for r in valid for h in hits(r)
            ),
            "first_turn_full": count([r for r in valid if hits(r, 1)]),
            "first_turn_repeat": count([r for r in valid if len(hits(r, 1)) > 1]),
            "second_turn_full": count([r for r in valid if hits(r, 2)]),
            "second_turn_no_full": count([r for r in valid if not hits(r, 2)]),
            "second_turn_move": count([r for r in valid if hits(r, 2, "move")]),
            "second_turn_reset": count([r for r in valid if hits(r, 2, "reset")]),
            "both_turns_full": count([r for r in valid if hits(r, 1) and hits(r, 2)]),
            "any_repeat": count([r for r in valid if len(hits(r)) > 1]),
            "no_repeat": count([r for r in valid if len(hits(r)) == 1]),
            "no_full": count([r for r in valid if not hits(r)]),
            "blame_full": count([r for r in valid if hits(r, flag="blame")]),
            "excluded_tools": sum((Counter(r["excluded"]) for r in valid), Counter()),
        }

    return {arm: group(arm) for arm in ("orch", "pi", "opencode")}


def observe(rootfile):
    index = read(INDEX)
    if not __debug__ or budget_moved.observe(rootfile) != index:
        raise ValueError("enable assertions and use the registered historical traces")
    folders = {}
    for path in rootfile.read_text().splitlines():
        jobs = Path(path) / "jobs"
        for client in sorted(jobs.glob("client-*")) or [jobs]:
            for folder in (client / CROSS).glob("attempt-*"):
                key = sha(folder / "meter/manifest.json")
                assert key not in folders
                folders[key] = folder
    target = window()
    rows = [inspect(folders[r["manifest"]], r, target) for r in index["rows"]]
    return {
        "scope": (
            "Public budget repair. Historical versions pooled. Raw uses native "
            "records with a matched request prefix ending before the first "
            "plugin edit batch. Aligned additionally requires both full turns "
            "without historical gaps. No edit means unknown. A full sighting "
            "requires the seeded five lines together in one earlier body. "
            "Repeats count distinct tool results, including shell output. "
            "Line labels on OpenCode reads and git blame are verified. No "
            "expanded artifacts, arguments, failed tools or same-batch results. "
            "Returned text cannot establish attention or later retention."
        ),
        "script": sha(Path(__file__)),
        "budget_moved": sha(INDEX),
        "verification_paths": index["index"],
        "catalog": sha(CATALOG),
        "source": SOURCE,
        "base": BASE,
        "task": CROSS,
        "lines": [108, 112],
        "seeded_window_sha256": hashlib.sha256("\n".join(target).encode()).hexdigest(),
        "raw": summary(rows),
        "aligned": summary([r for r in rows if not r["gap"]]),
        "rows": rows,
    }


if __name__ == "__main__":
    print(json.dumps(observe(Path(sys.argv[1])), indent=2))
