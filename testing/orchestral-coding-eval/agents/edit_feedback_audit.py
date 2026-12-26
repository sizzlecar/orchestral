"""Audit edit results and self-corrections in registered public traces."""

import collections
import json
import re
import sys
from pathlib import Path

import before_move as before
import budget_moved as bm
from action_trace import load
from exercise_receipts import read
from move_shape import PRIOR
from verification_paths import CROSS, calls_in_order, matched, sha


def visible(a, arm):
    if arm == "orch":
        return json.dumps(a.result, ensure_ascii=False)
    if arm == "pi" and "content" in a.result:
        return "\n".join(
            x["text"] for x in a.result.get("content", []) if x.get("type") == "text"
        )
    return a.result.get("output", "")


def observe(roots):
    if not __debug__:
        raise ValueError("assertions required")
    folders = {}
    for path in roots.read_text().splitlines():
        jobs = Path(path) / "jobs"
        for client in sorted(jobs.glob("client-*")) or [jobs]:
            for folder in (client / CROSS).glob("attempt-*"):
                folders[sha(folder / "meter/manifest.json")] = folder
    idx = read(before.INDEX)
    firsts = read(PRIOR)
    assert before.observe(roots) == firsts
    out = collections.defaultdict(list)
    for row, first in zip(idx["rows"], firsts["rows"], strict=True):
        if not first["edit"]:
            continue
        arm = row["arm"]
        f = folders[row["manifest"]]
        actions = load(f, arm, 2, expand_artifacts=False)
        calls = calls_in_order(f / "meter/turn-2.jsonl")
        edits = [
            a for a in actions if a.tool in before.EDIT and bm.source in str(a.args)
        ]

        out[arm].append((row, first, f, actions, calls, edits))

    summary = {}
    for arm, rows in out.items():
        counts = collections.defaultdict(collections.Counter)
        for row, first, f, actions, calls, edits in rows:
            e = edits[0]
            text = visible(e, arm)
            c = counts[row["category"]]
            c["total"] += 1
            if arm == "opencode":
                assert e.result["metadata"]["diagnostics"] == {}
                assert (
                    e.result["output"]
                    == "Success. Updated the following files:\nM core/orchestral-core/src/project_instructions.rs\nM plugins/orchestral-project-instructions-fs/src/lib.rs"
                )
                c["lsp_off"] += int(read(f / "home/opencode.json")["lsp"] is False)
            if arm == "pi":
                assert (
                    text
                    == "Successfully replaced 1 block(s) in plugins/orchestral-project-instructions-fs/src/lib.rs."
                )
            if arm == "orch":
                assert set(e.result) == {"changes", "changed_files"}
            if "String::from_utf8(bytes)" in str(e.args):
                c["call_includes_move"] += 1
            if "String::from_utf8(bytes)" in str(
                e.result.get("details", e.result.get("metadata", {})).get("diff", "")
            ):
                c["metadata_diff_move"] += 1
            if re.search(
                r"E0382|borrow of moved|LSP error|diagnostic", text, re.IGNORECASE
            ):
                c["diagnostic"] += 1
            if "String::from_utf8(bytes)" in text or bm.bad in text:
                c["code"] += 1
            if not row["first_plugin_edit_reads_after_move"]:
                continue
            j = next(
                k
                for k, (_, _, batch) in enumerate(matched(calls, actions), 1)
                if e in batch
            )
            assert j == first["edit"][1]
            stop = edits[1]
            emitted = []
            for k, (_, _, batch) in enumerate(matched(calls, actions), 1):
                if stop in batch:
                    c["same_request"] += int(k == j)
                    c["next_request"] += int(k == j + 1)
                    if k == j + 1 and len(emitted) == 1:
                        c["edit_only"] += 1
                    break
                if k >= j:
                    emitted.extend(batch)
            texts = [visible(a, arm) for a in emitted]
            flags = {
                "git_diff": any(
                    "git diff" in a.args.get("cmd", a.args.get("command", ""))
                    for a in emitted
                ),
                "move": any("String::from_utf8(bytes)" in t for t in texts),
                "both": any(
                    "String::from_utf8(bytes)" in t and bm.bad in t for t in texts
                ),
                "bad": any(bm.bad in t for t in texts),
                "compiler": any("E0382" in t for t in texts),
                "read": any(
                    a.tool in ["file_read", "read"] and bm.source in str(a.args)
                    for a in emitted
                ),
            }
            c.update(key for key, present in flags.items() if present)
        summary[arm] = dict(counts)
    return {
        "scope": "First successful plugin edit on one public Rust repair. Check tool reply text and batches up to the corrective edit. Native metadata is counted separately. No claim about model attention or provider retention.",
        "driver": sha(Path(__file__)),
        "index": sha(before.INDEX),
        "visibility": sha(PRIOR),
        "clients": summary,
    }


if __name__ == "__main__":
    print(json.dumps(observe(Path(sys.argv[1])), indent=2))
