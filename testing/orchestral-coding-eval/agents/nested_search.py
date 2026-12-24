"""Replay initial workspace text queries in four development diagnosis cases."""

import argparse
import hashlib
import os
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


def study(args):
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
            for (rep, request, q), old, new in zip(
                cases, pages["before"], pages["after"], strict=True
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
            if snapshot(root)[0] != initial:
                raise ValueError("changed files")
    if trials:
        raise ValueError("unexpected attempts")
    return {
        "scope": "Development localization only. Pre-edit root text_search in the first three requests. Two alternating passes per build at 1 MiB. Compare paths and line numbers against rg. No live success credit.",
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
    options = p.parse_args()
    if options.output.exists():
        p.error("use a new output")
    save(options.output, study(options))
