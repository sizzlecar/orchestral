"""Compare dedicated file pages in the intact, read-only first turns."""

import argparse
import re
from collections import Counter
from pathlib import Path

from a_replacement import attempt_dir
from action_trace import load
from exercises import HERE, save, sha
from response_rounds import matched, read
from score import calls_in_order
from workspace_trace import events

INTACT = HERE.parent / "reports/2026-12-24-resume-intact.json"
SUFFIX = re.compile(
    r"\n\n\[(?:Showing lines (\d+)-(\d+) of \d+(?: \([^)]+ limit\))?|\d+ more lines in file)\. Use offset=(\d+) to continue\.\]\Z"
)


def page(call):
    result = call.result
    if call.tool == "file_read":
        if result.get("kind") == "artifact":
            return None
        first, last = result["start_line"], result["end_line"]
        text = result["content"]
        if result["truncated_line_numbers"] or (
            not result["eof"] and not text.endswith("\n")
        ):
            raise ValueError("incomplete source line")
        lines = text.removesuffix("\n").split("\n") if text else []
        path = (result["workspace"], result["path"], result["revision"])
    elif call.tool == "read":
        (part,) = result["content"]
        text = part["text"]
        first = call.args.get("offset", 1)
        path = call.args["path"]
        suffix = SUFFIX.search(text)
        if suffix:
            text = text[: suffix.start()]
            last = int(suffix[3]) - 1
            if suffix[1] and (int(suffix[1]), int(suffix[2])) != (first, last):
                raise ValueError("unexpected displayed range")
            lines = text.split("\n")
        else:
            lines = text.removesuffix("\n").split("\n") if text else []
            last = first + len(lines) - 1
        clip = (result.get("details") or {}).get("truncation")
        if clip and (not suffix or text != clip["content"]):
            raise ValueError("inconsistent truncated page")
    else:
        raise ValueError("not a read")
    if last - first + 1 != len(lines) or (last - first + 1) > call.args.get(
        "limit", len(lines)
    ):
        raise ValueError("unexpected line count")
    return path, first, lines


def count(batches):
    seen = {}
    counts = Counter()
    for _, _, batch in batches:
        pending = {}
        calls = 0
        for call in batch:
            if call.tool not in ("file_read", "read"):
                continue
            counts["calls"] += 1
            calls += 1
            if "limit" not in call.args:
                counts["default_limit"] += 1
            elif call.args["limit"] >= 1000:
                counts["requested_1000_or_more"] += 1
            if call.error:
                counts["failed"] += 1
                continue
            chunk = page(call)
            if chunk is None:
                counts["archives"] += 1
                continue
            path, start, lines = chunk
            prior = seen.get(path, {})
            overlap = 0
            for index, line in enumerate(lines, start):
                if index in prior:
                    if prior[index] != line:
                        raise ValueError("source changed")
                    overlap += 1
                if pending.setdefault(path, {}).setdefault(index, line) != line:
                    raise ValueError("different concurrent lines")
            counts.update(
                inline=len(lines),
                repeated=overlap,
                adjacent=int(start - 1 in prior and not overlap),
                short_range=int(len(lines) <= 200),
                previously_read_file=int(bool(prior)),
                fully_repeated=int(bool(lines) and overlap == len(lines)),
            )
        if calls:
            counts["batches"] += 1
            counts["mixed"] += int(calls < len(batch))
            counts["additional_reads_in_batch"] += calls - 1
        for path, rows in pending.items():
            seen.setdefault(path, {}).update(rows)
    return counts


def report(root):
    prior = read(INTACT)
    plan = read(root / "plan.json")
    if sha(root / "plan.json") != prior["registration"]:
        raise ValueError("changed trial")
    records = []
    totals = {a: Counter() for a in ("pi", "orch")}
    for row in prior["rows"]:
        entry = row["order"]
        arm = entry[2]
        if arm not in totals:
            continue
        folder = attempt_dir(root, plan, entry)
        if sha(folder / "result.json") != row["result"] or events(folder / "meter", 1):
            raise ValueError("changed attempt or inspection writes")
        rounds = matched(
            calls_in_order(folder / "meter/turn-1.jsonl"),
            load(folder, arm, 1, expand_artifacts=False),
        )
        values = count(rounds)
        totals[arm].update(values)
        records.append({"order": entry, "metrics": values})
    return {
        "scope": "Read-only turn, dedicated file reads only. Same path, line and text in an earlier model batch. Excludes search, shell and stored bodies. Native outputs before context compaction.",
        "driver": sha(Path(__file__)),
        "trace": sha(HERE / "action_trace.py"),
        "intact": sha(INTACT),
        "totals": totals,
        "records": records,
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path)
    p.add_argument("output", type=Path)
    args = p.parse_args()
    save(args.output, report(args.root))
