"""Replay initial public D09 searches against the same checkout, offline."""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercise_stage import match_registration
from exercises import practice, sha, snapshot


def compact(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def lines(view):
    result = []
    for group in view["matches"]:
        if "file_columns" in view:
            group = dict(zip(view["file_columns"], group, strict=True))
        rows = group["rows"] if "rows" in group else [[group["line_number"]]]
        result.extend((group["path"], row[0]) for row in rows)
    return result


def replay(binary, root, queries, *, tool="text_search"):
    result = subprocess.check_output(
        [binary, "--ignored", "--exact", f"replay_{tool}_projection", "--nocapture"],
        env=dict(
            os.environ,
            ORCH_SEARCH_SNAPSHOT=str(root),
            ORCH_SEARCH_QUERIES=json.dumps(queries),
        ),
        timeout=60,
    ).splitlines()
    views = [json.loads(s[11:]) for s in result if s.startswith(b"projection ")]
    times = [int(s.split()[1]) for s in result if s.startswith(b"scan ")]
    if not len(views) == len(times) == len(queries):
        raise ValueError("missing projection or timing")
    return views, sum(times)


def reference(root, query):
    if set(query) - {"include", "limit", "path", "pattern", "context"}:
        raise ValueError("unrecognized search options")
    rows = subprocess.check_output(
        [
            "rg", "-n", "--hidden", "--no-ignore-global", "--no-config",
            "-g", "!.git", "-g", query["include"], "--", query["pattern"], ".",
        ],
        cwd=root,
        timeout=30,
    ).decode().splitlines()
    return {
        (path.removeprefix("./"), int(line))
        for path, line, _ in (s.split(":", 2) for s in rows)
    }


def summarize(view, truth, target, limit):
    page = lines(view)
    if not len(page) == len(set(page)) == min(limit, len(truth)) or set(page) - truth:
        raise ValueError("duplicate, missing or unconfirmed matches")
    if (view["completeness"] == "complete") != (len(truth) == len(page)):
        raise ValueError("wrong completeness flag")
    return {
        "paths": len({p for p, _ in page}),
        "target_lines": sum(p == target for p, _ in page),
        "bytes": len(compact(view)),
    }


def initial_searches(args, root):
    campaign = args.campaign
    plan = read(campaign / "plan.json")
    registration = match_registration(plan, args.registration)
    task = practice.TASKS["D09"]
    (target,) = {edit[0] for edit in task["edits"]}
    if plan["tasks"] != sha(practice.HERE / "tasks.json"):
        raise ValueError("different practice suite")
    practice.prepare(task, root)
    initial, _ = snapshot(root)
    cases = []
    for rep in range(1, 6):
        folder = campaign / f"D09-{rep}-orch"
        if read(folder / "initial.json") != initial or read(folder / "window.json")[
            "order"
        ] != ["D09", rep, "orch"]:
            raise ValueError("different attempt or workspace")
        for action in load(folder, "orch", 1):
            if action.start <= 3 and action.tool == "text_search" and action.args.get("path", ".") == ".":
                cases.append((rep, action))
    if not cases:
        raise ValueError("empty replay")
    return registration, target, cases


def study(args, root):
    registration, target, cases = initial_searches(args, root)
    queries = [a.args for _, a in cases]
    binaries = {"control": args.control.resolve(), "candidate": args.candidate.resolve()}
    views = {}
    scans = {k: [] for k in binaries}
    for i in range(6):
        for key in (reversed(binaries) if i % 2 else binaries):
            data, micros = replay(binaries[key], root, queries)
            if views.setdefault(key, data) != data:
                raise ValueError("unstable projections")
            scans[key].append(micros)
    records = []
    for (rep, action), old, new in zip(cases, *views.values(), strict=True):
        truth = reference(root, action.args)
        if lines(old) != lines(action.result):
            raise ValueError("control differs from original path and line sequence")
        if len(truth) <= action.args["limit"] and old != new:
            raise ValueError("changed complete output")
        records.append({
            "repetition": rep,
            "request": action.start,
            "query": hashlib.sha256(compact(action.args)).hexdigest(),
            "reference_lines": len(truth),
            "reference_target_lines": sum(p == target for p, _ in truth),
            "control": summarize(old, truth, target, action.args["limit"]),
            "candidate": summarize(new, truth, target, action.args["limit"]),
        })
    return {
        "scope": "Public D09, workspace text searches in requests 1-3. Target is the file edited by the fixture. Offline visibility only. No task, cost or performance verdict.",
        "registration": registration,
        "source": practice.SUITE["revision"],
        "driver": sha(Path(__file__)),
        "binaries": {k: sha(v) for k, v in binaries.items()},
        "batch_microseconds": scans,
        "records": records,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("campaign", "registration", "control", "candidate"):
        parser.add_argument(field, type=Path)
    opts = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        print(json.dumps(study(opts, Path(directory).resolve() / "repo"), indent=2))
