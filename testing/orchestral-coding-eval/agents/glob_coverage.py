"""Offline replay of pre-edit globs in the registered public diagnosis study."""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

from action_trace import EDITS, load
from exercise_receipts import read
from exercises import practice, sha, snapshot
from search_coverage import compact, replay


def reference(root, query):
    scope = Path(query.get("path", "."))
    if (
        set(query) - {"path", "pattern", "limit"}
        or scope.is_absolute()
        or ".." in scope.parts
        or not query["pattern"].startswith("**/")
    ):
        raise ValueError("unsupported glob or root")
    result = subprocess.run(
        [
            "rg",
            "--files",
            "--hidden",
            "--no-config",
            "--no-ignore-global",
            "-g",
            query["pattern"],
            "-g",
            "!.git",
            "--",
            str(scope),
        ],
        cwd=root,
        check=False,
        capture_output=True,
        timeout=30,
    )
    if result.returncode not in (0, 1) or result.stderr:
        raise ValueError("reference search failed")
    return {Path(p) for p in result.stdout.decode().splitlines()}


def coverage(view, truth, query, target):
    paths = [Path(p) for p in view["matches"]]
    if (
        len(paths) != min(query.get("limit", 100), len(truth))
        or not set(paths) <= truth
        or view["matches"] != sorted(set(view["matches"]))
        or view["completeness"]
        != ("complete" if len(truth) == len(paths) else "partial")
    ):
        raise ValueError("unconfirmed glob page")
    subtrees = Counter()
    for path in paths:
        parts = path.relative_to(query.get("path", ".")).parts
        subtrees[parts[0] if len(parts) > 1 else "."] += 1
    return {
        "returned": len(paths),
        "parents": len({p.parent for p in paths}),
        "branches": len(subtrees),
        "largest_branch": max(subtrees.values(), default=0),
        "target_package": sum(target.parent.parent in p.parents for p in paths),
        "target_file": target in paths,
        "bytes": len(compact(view)),
    }


def study(args, root):
    plan = read(args.campaign / "plan.json")
    if (
        read(args.registration)
        != {k: v for k, v in plan.items() if k not in ("config", "started")}
        or plan["panel"] != "diagnosis"
        or plan["original"] != ["D09"]
        or plan["cases"]["D09"] != practice.TASKS["D09"]
        or plan["source"] != practice.SUITE["revision"]
    ):
        raise ValueError("different registered study or source")
    task = plan["cases"]["D09"]
    (target,) = {Path(edit[0]) for edit in task["edits"]}
    practice.prepare(task, root)
    initial, _ = snapshot(root)
    cases = []
    for rep in range(1, 6):
        folder = args.campaign / f"D09-{rep}-orch"
        if read(folder / "initial.json") != initial or read(folder / "window.json")[
            "order"
        ] != ["D09", rep, "orch"]:
            raise ValueError("different workspace or attempt")
        actions = load(folder, "orch", 1)
        edit = min((a.start for a in actions if a.tool in EDITS), default=float("inf"))
        cases.extend(
            (rep, a)
            for a in actions
            if a.tool == "file_search" and a.end is not None and a.end < edit
        )
    if not cases:
        raise ValueError("missing recorded searches")
    queries = [a.args for _, a in cases]
    binaries = {
        "control": args.control.resolve(),
        "candidate": args.candidate.resolve(),
    }
    views = {}
    times = {k: [] for k in binaries}
    for i in range(6):
        for key in reversed(binaries) if i % 2 else binaries:
            pages, us = replay(binaries[key], root, queries, tool="file_search")
            if views.setdefault(key, pages) != pages:
                raise ValueError("unstable projection")
            times[key].append(us)
    records = []
    for (rep, action), old, new in zip(cases, *views.values(), strict=True):
        if action.result != old:
            raise ValueError("control diverged from recorded page")
        if old["completeness"] == "complete" and new != old:
            raise ValueError("changed complete page")
        truth = reference(root, action.args)
        records.append(
            {
                "repetition": rep,
                "request": action.start,
                "query": hashlib.sha256(compact(action.args)).hexdigest(),
                "reference": len(truth),
                "control": coverage(old, truth, action.args, target),
                "candidate": coverage(new, truth, action.args, target),
            }
        )
    return {
        "scope": "Public D09. All completed file searches before the first edit tool. Identical queries are repeated observations, not independent tasks. Offline path visibility only.",
        "source": plan["source"],
        "registration": sha(args.registration),
        "driver": sha(Path(__file__)),
        "replay": sha(Path(__file__).with_name("search_coverage.py")),
        "binaries": {k: sha(v) for k, v in binaries.items()},
        "batch_microseconds": times,
        "records": records,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("campaign", "registration", "control", "candidate"):
        parser.add_argument(field, type=Path)
    with tempfile.TemporaryDirectory() as directory:
        print(
            json.dumps(
                study(parser.parse_args(), Path(directory).resolve() / "workspace"),
                indent=2,
            )
        )
