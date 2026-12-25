"""Count native follow-up operations after file_edit. No inference of motive."""

import json
import sys
from collections import Counter
from pathlib import Path

from action_trace import load
from exercises import HERE, sha
from foreground_visibility import cases
from response_rounds import matched
from score import calls_in_order


def navigation(rounds):
    counts = Counter()
    edited = {}
    for _, _, batch in rounds:
        # Calls submitted together cannot know one another's results.
        for a in batch:
            if not edited:
                break
            if a.tool in ("file_read", "text_search", "file_search"):
                counts[a.tool] += 1
                key = a.args.get("path")
                if key in edited:
                    counts["same_path_" + a.tool] += 1
                    if a.tool == "file_read" and a.args.get("offset") in edited[key]:
                        counts["matching_offset"] += 1
                elif a.args.get("include") in edited:
                    counts["same_include_" + a.tool] += 1
            if a.tool == "exec_command":
                words = a.args["cmd"].split()
                counts["command"] += 1
                if words[:1] == ["git"]:
                    counts["starts_git"] += 1
                if words[:1] == ["cargo"]:
                    counts["starts_cargo"] += 1
        for a in batch:
            if a.tool not in {"file_edit", "apply_patch", "file_write"} or a.error:
                continue
            if a.tool == "file_edit":
                counts["success"] += 1
            for change in a.result.get("changes", []):
                key = change["path"]
                if a.tool == "file_edit":
                    lines = change.get("review_lines", [])
                    counts["changed"] += 1
                    counts["with_lines"] += int(bool(lines))
                    edited[key] = lines
                elif key in edited:
                    # A later write invalidates the last known offsets.
                    edited[key] = []
    return counts


def history(prior, recovery, transfer):
    receipt = HERE.parent / "reports/2026-12-24-foreground-nine.json"
    total = Counter()
    visits = []
    for key, folder, _, _, turns in cases(prior, recovery, transfer, receipt):
        if key[-1] != "orch":
            continue
        total["sessions"] += 1
        for i in range(1, turns + 1):
            actions = load(folder, "orch", i, expand_artifacts=False)
            calls = calls_in_order(folder / f"meter/turn-{i}.jsonl")
            stats = navigation(matched(calls, actions))
            total.update(stats)
            if any(stats[k] for k in ("file_read", "text_search", "file_search")):
                visits.append({"session": key, "turn": i, "counts": stats})
    return {
        "receipt": sha(receipt),
        "scope": "Within each turn, after a committed file_edit change. Counts operations, not saved requests. A matching offset alone cannot establish intent. Shell labels only cover the leading command.",
        "counts": total,
        "visits": visits,
    }


if __name__ == "__main__":
    print(json.dumps(history(*map(Path, sys.argv[1:])), indent=2))
