"""Compare literal source lines seen through text_search with later file_read windows."""

import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

from action_trace import load
from exercises import sha
from foreground_visibility import ROOT, cases
from response_rounds import matched
from score import calls_in_order


def lines(page):
    for group in page["matches"]:
        if isinstance(group, list):
            group = dict(zip(page["file_columns"], group, strict=True))
        path = group["path"]
        if "lines" in group:
            for number, text, *_ in group["lines"]:
                yield path, number, text
            continue
        matches = (
            (
                dict(zip(page["match_columns"], row, strict=True))
                for row in group["rows"]
            )
            if "rows" in group
            else [group]
        )
        for hit in matches:
            n = hit["line_number"]
            before = hit.get("context_before", [])
            if not hit.get("preview_truncated"):
                yield path, n, hit["preview"]
            for number, text in enumerate(before, n - len(before)):
                yield path, number, text
            for number, text in enumerate(hit.get("context_after", []), n + 1):
                yield path, number, text


def measure(batches, *, allow_mixed=False):
    stats = Counter(identical=0, partial=0, disjoint=0, same_path=0, lines=0, known=0)
    windows = []
    seen = defaultdict(dict)
    for i, batch in batches:
        current = []
        for a in batch:
            r = a.result
            if a.tool == "text_search":
                stats["queries"] += 1
                if not a.error and "matches" in r:
                    current.extend(lines(r))
            if a.tool != "file_read":
                continue
            stats["reads"] += 1
            if a.error or "content" not in r or r["path"] not in seen:
                continue
            # A line-limited window can contain intact lines without reaching EOF.
            if r["truncated"] and (
                r["truncation_reasons"] != ["line_limit"] or r["truncated_line_numbers"]
            ):
                stats["excluded_clipped"] += 1
                continue
            prior = seen[r["path"]]
            contents = r["content"].split("\n")
            if not contents[-1]:
                contents.pop()
            if not contents:
                continue
            if r["start_line"] + len(contents) - 1 != r["end_line"]:
                raise ValueError("unexpected line range")
            overlap = sum(
                prior.get(n) == line.removesuffix("\r")
                for n, line in enumerate(contents, r["start_line"])
            )
            stats["same_path"] += 1
            stats["lines"] += len(contents)
            stats["known"] += overlap
            category = (
                "identical"
                if overlap == len(contents)
                else ("partial" if overlap else "disjoint")
            )
            stats[category] += 1
            windows.append({"request": i, "lines": len(contents), "overlap": overlap})
        # Never credit a same-batch observation. After a potentially mutating
        # batch, keep no windows, even if the command was likely read-only.
        if any(
            a.tool
            not in {
                "text_search",
                "file_read",
                "file_search",
                "artifact_read",
                "session_read",
            }
            for a in batch
        ):
            seen.clear()
            if not allow_mixed or any(
                a.tool
                not in {
                    "text_search",
                    "file_read",
                    "file_search",
                    "artifact_read",
                    "session_read",
                    "exec_command",
                }
                for a in batch
            ):
                continue
        for path, n, text in current:
            seen[path][n] = text
    return stats, windows


def replay(prior, recovery, transfer):
    receipt = ROOT / "reports/2026-12-24-foreground-nine.json"
    totals = Counter()
    mixed = Counter()
    details = []
    for key, folder, _, _, turns in cases(prior, recovery, transfer, receipt):
        if key[-1] != "orch":
            continue
        totals["sessions"] += 1
        for turn in range(1, turns + 1):
            raw = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
            actions = load(folder, "orch", turn, expand_artifacts=False)
            batches = [(r["index"], batch) for _, r, batch in matched(raw, actions)]
            strict, _ = measure(batches)
            stats, windows = measure(batches, allow_mixed=True)
            totals.update(strict)
            mixed.update(stats)
            if windows:
                details.append(
                    {"case": key[1], "rep": key[2], "turn": turn, "windows": windows}
                )
    return {
        "receipt": sha(receipt),
        "scope": "Orch only. Observed single-workspace windows in the same turn. Include intact line-limited windows. Exclude clipped lines and same-batch search results. Also report a sensitivity check that keeps search results from batches containing commands. Details include these batches. Line equality does not establish equivalent raw bytes or read authority.",
        "counts": totals,
        "including_command_siblings": mixed,
        "details": details,
    }


if __name__ == "__main__":
    print(json.dumps(replay(*map(Path, sys.argv[1:])), indent=2))
