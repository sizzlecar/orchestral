"""Offline comparison of overlapping search contexts, public A and D only."""

import argparse
import json
import os
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

import a_argument_costs
from action_trace import load
from exercises import save, sha
from response_rounds import read

ROOT = Path(__file__).resolve().parents[3]
SOURCE = ROOT / "core/orchestral-runtime/src/tools/builtin/model_output.rs"
FIELDS = ["line_number", "column", "match_start_byte", "match_end_byte", "preview"]
BEFORE = "context_before"
AFTER = "context_after"
REPLAY = "tools::builtin::model_output::tests::replay_search_observations"


def wire(page):
    return json.dumps(
        page, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode()


def fixture(page):
    columns = page["match_columns"]
    shared = "match_start_byte" in page
    if shared:
        if page["match_start_byte"] != "column - 1" or "match_start_byte" in columns:
            raise ValueError("unknown byte position")
        columns = [*columns[:2], "match_start_byte", *columns[2:]]
    if columns[:5] != FIELDS or columns[5:] not in (
        [],
        [BEFORE],
        [AFTER],
        [BEFORE, AFTER],
    ):
        raise ValueError("unexpected columns")
    hits = []
    for file in page["matches"]:
        if set(file) != {"path", "rows"}:
            raise ValueError("unverified search group")
        for row in file["rows"]:
            if shared:
                if len(row) < 2 or type(row[1]) is not int or row[1] < 1:
                    raise ValueError("missing one-based column")
                row = [*row[:2], row[1] - 1, *row[2:]]
            hits.append(
                {
                    "path": file["path"],
                    "preview_truncated": False,
                    BEFORE: [],
                    AFTER: [],
                    **dict(zip(columns, row, strict=True)),
                }
            )
    return {
        "hits": hits,
        "metadata": {
            k: v
            for k, v in page.items()
            if k not in ("matches", "match_columns", "match_start_byte")
        },
    }


def restore(view):
    if view["line_columns"] != ["line_number", "text", "match_if_present"] or view[
        "match_columns"
    ] != FIELDS[1:4] + ["lines_before", "lines_after"]:
        raise ValueError("changed line columns")
    hits = []
    for group in view["matches"]:
        if set(group) != {"path", "lines"}:
            raise ValueError("unexpected file shape")
        lines = {}
        covered = set()
        for row in group["lines"]:
            if len(row) not in (2, 3) or row[0] in lines:
                raise ValueError("ambiguous source row")
            lines[row[0]] = row[1]
        for row in group["lines"]:
            if len(row) != 3:
                continue
            n, text, (col, start, end, before, after) = row
            covered.update(range(n - before, n + after + 1))
            hits.append(
                {
                    "path": group["path"],
                    "preview_truncated": False,
                    "line_number": n,
                    "column": col,
                    "match_start_byte": start,
                    "match_end_byte": end,
                    "preview": text,
                    BEFORE: [lines[j] for j in range(n - before, n)],
                    AFTER: [lines[j] for j in range(n + 1, n + after + 1)],
                }
            )
        if covered != set(lines):
            raise ValueError("wrong context ranges")
    return {
        "hits": hits,
        "metadata": {
            k: v
            for k, v in view.items()
            if k not in ("matches", "match_columns", "line_columns")
        },
    }


def pages(opts):
    _, _, _, attempts = a_argument_costs.admitted(opts)
    for task, client, _, _, actions in attempts:
        if client == "orch":
            yield "A", task, actions
    receipts = [r for r in read(opts.collection)["rows"] if r["order"][2] == "orch"]
    if len(receipts) != 100 or {tuple(r["order"]) for r in receipts} != {
        (f"D{i:02d}", j, "orch") for i in range(1, 21) for j in range(1, 6)
    }:
        raise ValueError("incomplete public panel")
    for r in receipts:
        name = "-".join(map(str, r["order"]))
        (folder,) = [
            p / name
            for p in (opts.public, opts.public.with_name(opts.public.name + "-suffix"))
            if (p / name).exists()
        ]
        if (
            sha(folder / "result.json") != r["result"]
            or len(read(folder / "result.json")["turns"]) != r["turns"]
        ):
            raise ValueError("wrong public receipt")
        for i in range(1, r["turns"] + 1):
            yield "D", r["order"][0], load(folder, "orch", i)


def replay(observations):
    return replay_inputs([fixture(page) for _, _, page in observations])


def replay_inputs(inputs):
    with tempfile.TemporaryDirectory(prefix="search-lines-") as tmp:
        root = Path(tmp)
        (root / "input.json").write_bytes(wire(inputs))
        proc = subprocess.run(
            [
                "cargo",
                "test",
                "--offline",
                "--locked",
                "-p",
                "orchestral-runtime",
                "--lib",
                REPLAY,
                "--",
                "--exact",
                "--ignored",
            ],
            env={**os.environ, "ORCH_EVAL_SEARCH_DIR": tmp},
            cwd=ROOT,
            check=True,
            capture_output=True,
            text=True,
            timeout=480,
        )
        if f"test {REPLAY} ... ok" not in proc.stdout.splitlines():
            raise ValueError("missing replay")
        return read(root / "output.json")


def previous_format(page):
    # The retained pre-change runtime already packs partial pages with >=8
    # file groups. The initial A/D panel predates that independent change.
    if page["completeness"] != "partial" or len(page["matches"]) < 8:
        return page
    columns = ["path", "rows"]
    if any(set(file) != set(columns) for file in page["matches"]):
        raise ValueError("unsupported wide file fields")
    return {
        **page,
        "file_columns": columns,
        "matches": [[file[key] for key in columns] for file in page["matches"]],
    }


def collect(opts):
    rows = []
    stats = {"A": Counter(), "D": Counter()}
    changed = {"A": set(), "D": set()}
    for panel, task, actions in pages(opts):
        summary = stats[panel]
        summary.update(turns=1)
        for action in actions:
            if action.tool != "text_search":
                continue
            page = action.result
            summary.update(calls=1)
            if action.error or "match_columns" not in page:
                summary.update(
                    excluded_errors=int(action.error),
                    excluded_ungrouped=int(not action.error),
                )
                continue
            rows.append((panel, task, page))
    for (panel, task, page), view in zip(rows, replay(rows), strict=True):
        previous = previous_format(page)
        before = wire(previous)
        after = wire(view)
        summary = stats[panel]
        if "file_columns" in previous:
            summary.update(prior_wide=1)
            if before != after:
                raise ValueError("changed wide page")
        elif "line_columns" in view:
            if wire(restore(view)) != wire(fixture(page)) or len(after) >= len(before):
                raise ValueError("lossy or larger page")
            changed[panel].add(task)
            summary.update(
                changed=1, changed_before=len(before), changed_after=len(after)
            )
        elif before != after:
            raise ValueError("unexpected change to existing format")
        summary.update(
            grouped=1,
            hits=len(fixture(page)["hits"]),
            before=len(before),
            after=len(after),
        )
    for panel, summary in stats.items():
        summary.update(changed_tasks=len(changed[panel]))
    return {
        "scope": "Public A and D grouped text search model views. Reconstruct fields and windows. Apply the preceding runtime's wide partial page format to both sides. Compact UTF-8 JSON bytes, not cost, tokens, model understanding or task scores. Ungrouped pages and errors excluded.",
        "driver": sha(Path(__file__)),
        "projection": sha(SOURCE),
        "replay": sha(SOURCE.with_suffix("") / "tests.rs"),
        "mix": sha(opts.mix),
        "collection": sha(opts.collection),
        "stats": stats,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in (
        "root",
        "original",
        "output",
        "receipt",
        "index",
        "panel",
        "mix",
        "waits",
        "public",
        "collection",
        "report",
    ):
        parser.add_argument(key, type=Path)
    opts = parser.parse_args()
    if opts.report.exists():
        parser.error("new output required")
    save(opts.report, collect(opts))
