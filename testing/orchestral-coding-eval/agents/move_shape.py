"""Inspect first plugin edit arguments in 84 historic public A repairs only."""

import hashlib
import json
import sys
from collections import Counter
from itertools import groupby
from pathlib import Path

import before_move
import budget_moved
from action_trace import load
from exercises import HERE, sha
from verification_paths import CROSS, calls_in_order, matched, read

PRIOR = HERE.parent / "reports/2026-12-26-before-move.json"
FAULT = HERE.parent / "reports/2026-12-26-budget-moved.json"
INDEX = HERE.parent / "reports/2026-12-26-verification-paths.json"
SOURCE = budget_moved.source
CORE = "core/orchestral-core/src/project_instructions.rs"


def hunks(action):
    """Return independent old and new sides, including unchanged patch context."""
    args = action.args
    if action.tool == "apply_patch":
        patch = args.get("patch") or args["patchText"]
        (section,) = [
            s
            for s in patch.split("*** Update File: ")[1:]
            if s.splitlines()[0].endswith(SOURCE)
        ]
        lines = section.splitlines()[1:]
        for boundary, group in groupby(lines, lambda s: s.startswith(("@@", "***"))):
            if not boundary:
                part = list(group)
                assert all(s.startswith(("+", "-", " ")) for s in part)
                yield tuple(
                    [s[1:] for s in part if s.startswith((" ", sign))] for sign in "-+"
                )
    else:
        assert args["path"].endswith(SOURCE)
        for edit in args.get("edits", [args]):
            yield tuple(
                (edit.get(key + "Text") or edit[key + "_text"]).splitlines()
                for key in ("old", "new")
            )


def shape(folder, row, target):
    arm = row["arm"]
    events = load(folder, arm, 2, expand_artifacts=False)
    calls = calls_in_order(folder / "meter/turn-2.jsonl")
    previous = []
    for step, (_, _, batch) in enumerate(matched(calls, events), 1):
        edits = [a for a in batch if a.tool in before_move.EDIT]
        plugin = [a for a in edits if SOURCE in str(a.args)]
        if not plugin:
            previous.extend(edits)
            continue
        (action,) = plugin
        assert not action.error and row["edit"] == [2, step]
        core = [a for a in previous + edits if CORE in str(a.args)][-1]
        assert not core.error
        joint = (
            "same_tool"
            if core is action
            else ("same_request" if core in edits else "earlier_request")
        )
        parts = list(hunks(action))
        ((old, new),) = [(o, n) for o, n in parts if target[-1] in o]
        move = target[0] in old
        assert move == ("\n".join(target) in "\n".join(old))
        assert move == any(target[0] in o for o, _ in parts)
        digest = hashlib.sha256(
            json.dumps(parts, ensure_ascii=False).encode()
        ).hexdigest()
        # Separate the direct one-line subtraction from implementations that
        # first capture the length. Different strategies imply different spans.
        direct = any(
            s.strip() in {budget_moved.bad, "remaining -= content.len() as u64;"}
            for s in new
        )
        assert row["first_bad"] == any(s.strip() == budget_moved.bad for s in new)
        return {
            **{
                k: row[k]
                for k in (
                    "arm",
                    "manifest",
                    "binary",
                    "category",
                    "first_bad",
                    "e0382",
                    "gap",
                )
            },
            "edit_request": step,
            "tool": action.tool,
            "joint": joint,
            "batch_size": len(batch),
            "old_hunk_lines": len(old),
            "all_old_lines": sum(len(o) for o, _ in parts),
            "new_hunk_lines": len(new),
            "hunks": len(parts),
            "move": move,
            "direct": direct,
            "shape_digest": digest,
        }
    raise ValueError("no plugin edit")


def rates(rows):
    return {
        "n": len(rows),
        "initial_bad": sum(r["first_bad"] for r in rows),
        "pretest_correction": sum(
            r["category"] == "corrected_before_first_test" for r in rows
        ),
        "inflight_correction": sum(
            r["category"] == "corrected_while_first_test_pending" for r in rows
        ),
        "e0382": sum(r["e0382"] for r in rows),
    }


def summarize(rows):
    def group(key, which=rows):
        return {
            str(item): rates([r for r in which if r[key] == item])
            for item in sorted({r[key] for r in which})
        }

    return {
        "all": rates(rows),
        "binaries": len({r["binary"] for r in rows}),
        **{key: group(key) for key in ("move", "old_hunk_lines", "tool", "joint")},
        "direct_by_move": group("move", [r for r in rows if r["direct"]]),
        "without_move_by_tool": group("tool", [r for r in rows if not r["move"]]),
        "without_move_by_joint": group("joint", [r for r in rows if not r["move"]]),
    }


def observe(rootfile):
    if not __debug__:
        raise ValueError("run with assertions enabled")
    prior = read(PRIOR)
    fault = read(FAULT)
    assert prior["budget_moved"] == sha(FAULT) and prior["verification_paths"] == fault[
        "index"
    ] == sha(INDEX)
    selected = {r["manifest"]: r for r in prior["rows"] if r["edit"] is not None}
    assert len(selected) == 84
    faults = {r["manifest"]: r for r in fault["rows"] if r["manifest"] in selected}
    clients = {}
    for value in rootfile.read_text().splitlines():
        jobs = Path(value) / "jobs"
        for client in sorted(jobs.glob("client-*")) or [jobs]:
            clients[sha(client / "report.json")] = client
    target = before_move.window()
    assert (
        hashlib.sha256("\n".join(target).encode()).hexdigest()
        == prior["seeded_window_sha256"]
    )
    rows = []
    for item in read(INDEX)["rows"]:
        key = item["manifest"]
        if key not in selected:
            continue
        folder = clients[item["report"]] / CROSS / f"attempt-{item['repetition']}"
        assert sha(folder / "meter/manifest.json") == key
        assert budget_moved.audit(item, {key: folder}) == faults[key]
        assert before_move.inspect(folder, faults[key], target) == selected[key]
        rows.append(shape(folder, selected[key], target))
    assert Counter(r["arm"] for r in rows) == {"orch": 36, "pi": 24, "opencode": 24}
    groups = {
        "pooled": rows,
        **{
            arm: [r for r in rows if r["arm"] == arm]
            for arm in ("orch", "pi", "opencode")
        },
    }
    return {
        "scope": "One public repair, 84 observed edits only. Old-hunk lines include exact unchanged context and removed lines around the budget assignment, excluding other hunks. Move means the same old hunk included the consuming call and contiguous 108-112. Joint describes the core edit relative to plugin edit. All first turns returned those lines. Direct excludes length temporaries. Historical binaries pooled. Edit context is chosen jointly with the fix, not randomized or evidence of attention or causal benefit.",
        "driver": sha(Path(__file__)),
        "before_move": sha(PRIOR),
        "budget_moved": sha(FAULT),
        "summary": {k: summarize(v) for k, v in groups.items()},
        "aligned": {
            k: summarize([r for r in v if not r["gap"]]) for k, v in groups.items()
        },
        "rows": rows,
    }


if __name__ == "__main__":
    print(json.dumps(observe(Path(sys.argv[1])), indent=2))
