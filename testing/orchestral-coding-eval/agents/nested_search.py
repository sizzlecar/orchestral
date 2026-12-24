"""Replay initial workspace text queries in four development diagnosis cases."""

import argparse
import hashlib
import os
import re
import subprocess
import tempfile
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercises import HERE, practice, save, sha, snapshot
from response_rounds import matched
from score import calls_in_order
from search_budget import compare, metrics
from search_coverage import compact
from search_offsets import unpack

REPORTS = HERE.parent / "reports"
REGISTERED = REPORTS / "2026-12-23-coverage-registered.json"
ORIGINAL = REPORTS / "2026-12-23-coverage-original.json"


def reference(root, query):
    if query.keys() - {
        "include",
        "limit",
        "path",
        "pattern",
        "context",
        "case_sensitive",
    }:
        raise ValueError("unrecognized query")
    result = subprocess.run(
        [
            "rg",
            "-n",
            "--hidden",
            "--no-ignore-global",
            "--no-config",
            "-g",
            "!.git",
            "-g",
            query["include"],
            "-s" if query.get("case_sensitive", True) else "-i",
            "--",
            query["pattern"],
            ".",
        ],
        check=False,
        cwd=root,
        capture_output=True,
        timeout=30,
    )
    if result.returncode not in (0, 1) or result.stderr:
        raise ValueError("independent search failed")
    return {
        (path.removeprefix("./"), int(line))
        for path, line, _ in (
            s.split(":", 2) for s in result.stdout.decode().splitlines()
        )
    }


def counts(page, truth, target, limit):
    result = metrics(page, truth, target)
    if result["lines"] != min(limit, len(truth)) or result["limited"]:
        raise ValueError("unexpected partial result")
    hits = unpack(page)["hits"] if "match_columns" in page else page["matches"]
    return {
        **result,
        "parents": len({Path(hit["path"]).parent for hit in hits}),
        "bytes": len(compact(page)),
        "sha256": hashlib.sha256(compact(page)).hexdigest(),
    }


def expand_locations(page):
    if "match_columns" in page:
        expanded = unpack(page)
    else:
        expanded = {
            "hits": [item.copy() for item in page["matches"]],
            "metadata": {k: v for k, v in page.items() if k != "matches"},
        }
    # Grouped views keep ordered hints per file, not a row-to-hint index.
    locations = []
    for hit in expanded["hits"]:
        hint = hit.pop("nearby_test", None)
        if hint is not None:
            locations.append((hit["path"], hint["name"], hint["line_number"]))
    return expanded, locations


def check_locations(root, old, new):
    left, prior = expand_locations(old)
    right, current = expand_locations(new)
    if left != right:
        raise ValueError("location change altered hits, source context or metadata")
    i = 0
    added = []
    for entry in current:
        if i < len(prior) and entry == prior[i]:
            i += 1
        else:
            added.append(entry)
    if i != len(prior) or len(added) > 4 or len(set(current)) != len(current):
        raise ValueError("dropped, reordered, duplicate or excessive locations")
    for path, name, number in added:
        file = (root / path).resolve(strict=True)
        if not file.is_relative_to(root.resolve()) or file.suffix not in {".rs", ".py"}:
            raise ValueError("invalid source path")
        lines = file.read_text().splitlines()
        keyword = "fn" if file.suffix == ".rs" else "def"
        if not 1 <= number <= len(lines) or not re.match(
            rf"^\s*(?:async\s+)?{keyword}\s+{re.escape(name)}\(", lines[number - 1]
        ):
            raise ValueError("location is not the named declaration")
        if not any(
            hit["path"] == path and 0 < hit["line_number"] - number <= 64
            for hit in right["hits"]
        ):
            raise ValueError("no nearby match")
    return {
        "retained": len(prior),
        "additional": len(added),
        "bytes": len(compact(new)) - len(compact(old)),
    }


def study(args):
    locations = getattr(args, "locations", False)
    invoice = read(args.receipts)
    frozen = read(ORIGINAL)
    plan = read(REGISTERED)
    if (
        sha(args.receipts) != frozen["reconciliation"]
        or sha(REGISTERED) != frozen["registration"]
        or sha(args.root / "plan.json") != invoice["plan_digest"]
        or practice.SUITE["revision"] != plan["source"]
    ):
        raise ValueError("different registration")
    trials = {
        (r["task"], r["repetition"]): r["result_digest"]
        for r in invoice["attempts"]
        if r["arm"] == "orch"
    }
    binaries = {k: getattr(args, k).resolve() for k in ("before", "after")}
    rows = []
    for name, task in plan["cases"].items():
        (target,) = {change[0] for change in task["edits"]}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            practice.prepare(task, root)
            initial, _ = snapshot(root)
            cases = []
            for rep in range(1, 6):
                folder = args.root / f"{name}-{rep}-orch"
                if (
                    sha(folder / "result.json") != trials.pop((name, rep))
                    or read(folder / "window.json")["order"] != [name, rep, "orch"]
                    or read(folder / "initial.json") != initial
                ):
                    raise ValueError("different trace or initial files")
                calls = calls_in_order(folder / "meter/turn-1.jsonl")
                actions = load(folder, "orch", 1, expand_artifacts=False)
                batches = list(matched(calls, actions))
                for request, (phase, _, batch) in enumerate(batches[:3], 1):
                    if phase == "with_edit":
                        break
                    for a in batch:
                        if a.tool == "text_search" and a.args.get("path", ".") == ".":
                            cases.append((rep, request, a.args))
            queries = [q for _, _, q in cases]
            pages, _ = compare(binaries, root, queries, 1024, 2)
            if locations:
                tight, _ = compare(binaries, root, queries, 16, 2)
            for index, ((rep, request, q), old, new) in enumerate(
                zip(cases, pages["before"], pages["after"], strict=True)
            ):
                truth = reference(root, q)
                limit = q.get("limit", 50)
                if len(truth) <= limit and old != new:
                    raise ValueError("complete result changed")
                rows.append(
                    {
                        "case": name,
                        "attempt": rep,
                        "request": request,
                        "query": hashlib.sha256(compact(q)).hexdigest(),
                        "reference_hits": len(truth),
                        "target_matched": any(p == target for p, _ in truth),
                        "before": counts(old, truth, target, limit),
                        "after": counts(new, truth, target, limit),
                    }
                )
                if locations:
                    rows[-1]["locations"] = {
                        "1024": check_locations(root, old, new),
                        "16": check_locations(
                            root, tight["before"][index], tight["after"][index]
                        ),
                    }
            if snapshot(root)[0] != initial:
                raise ValueError("changed files")
    if trials:
        raise ValueError("unexpected attempts")
    return {
        "scope": "Development localization only. Pre-edit root text_search in the first three requests. Two alternating passes per build at 1 MiB. Compare paths and line numbers against rg. No live success credit.",
        **(
            {
                "locations_scope": "Also replay twice at 16 KiB. Verify identical matches, context and metadata, preserve prior hints, verify new declaration names and line numbers in source. Does not establish lexical containment, coverage or task success."
            }
            if locations
            else {}
        ),
        "registration": sha(REGISTERED),
        "receipts": sha(args.receipts),
        "driver": sha(Path(__file__)),
        "binaries": {k: sha(v) for k, v in binaries.items()},
        "rows": rows,
    }


if __name__ == "__main__":
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "receipts", "before", "after", "output"):
        p.add_argument(key, type=Path)
    p.add_argument("--locations", action="store_true")
    options = p.parse_args()
    if options.output.exists():
        p.error("use a new output")
    save(options.output, study(options))
