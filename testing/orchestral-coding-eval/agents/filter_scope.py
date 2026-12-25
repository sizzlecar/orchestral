"""Contrast observed status checks with the Git-backed historical D collection."""

import argparse
import itertools
import re
import subprocess
import sys
import tarfile
import tempfile
from collections import Counter
from dataclasses import replace
from io import BytesIO
from pathlib import Path

from action_trace import executions, load
from exercise_receipts import read
from exercises import HERE, save, sha
from public_replay import original_trial
from response_rounds import matched
from score import calls_in_order

REPORTS = HERE.parent / "reports"
PANEL = REPORTS / "2026-12-23-d-collection.json"
LIVE = REPORTS / "2026-12-26-filter-recovery.json"
STATUS = re.compile(r"git status(?: --short| -s| -sb| --branch| --porcelain)*")


def reproduce(root, registration, continuation):
    # The panel collector and its meter were frozen at different revisions.
    repo = HERE.parents[2]
    base = "79f2898b6d8513ef82f5fa6e5b6f1bd17deb36bd"
    modules = {
        "native.py": "e80aa68abd57d9d58491d72a81fdef574651269a",
        "meter.py": "65c9d8850f7051c4e2fc7f50348317d9888b2880",
        "session.py": "779f512bd0734a82419713009426740c791f34c6",
        "parallel_exercises.py": "fdcc902b45c2b9eb2ffb769d2887667bb7d2d16d",
    }

    def git(*args):
        return subprocess.check_output(["git", "-C", repo, *args])

    source = HERE.relative_to(repo)
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp).resolve()
        snapshot = git("archive", base, source, source.parent / "practice")
        with tarfile.open(fileobj=BytesIO(snapshot)) as archive:
            archive.extractall(work, filter="data")
        for name, revision in modules.items():
            (work / source / name).write_bytes(
                git("show", f"{revision}:{source / name}")
            )
        output = work / "recomputed.json"
        subprocess.run(
            [
                sys.executable,
                "-B",
                work / source / "d_collection.py",
                root.resolve(),
                registration.resolve(),
                continuation.resolve(),
                output,
            ],
            env={
                "PATH": "/usr/bin:/bin",
                "GIT_DIR": git("rev-parse", "--absolute-git-dir").decode().strip(),
                "GIT_WORK_TREE": str(work),
            },
            cwd=work,
            check=True,
        )
        assert output.read_bytes() == PANEL.read_bytes()


def receipts(root, registration):
    suffix = root.with_name(root.name + "-suffix")
    cont = suffix / "continuation.json"
    panel = read(PANEL)
    reproduce(root, registration, cont)
    pending = set(read(cont)["pending"])
    counts = {}
    missing = []
    for pos, row in enumerate(panel["rows"]):
        key = row["order"]
        arm = key[-1]
        folder = (suffix if pos in pending else root) / "-".join(map(str, key))
        folder = original_trial(root, folder, pos)
        assert sha(folder / "result.json") == row["result"]
        stats = counts.setdefault(arm, Counter())
        for turn in range(1, row["turns"] + 1):
            stats["turns"] += 1
            records = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
            acts = load(folder, arm, turn, expand_artifacts=False)
            try:
                batches = {r["index"]: batch for _, r, batch in matched(records, acts)}
            except (ValueError, KeyError) as exc:
                if str(exc) not in {
                    "'calls'",
                    "incomplete or inconsistent tool observations",
                }:
                    raise
                missing.append({"trial": key, "turn": turn, "issue": str(exc)})
                continue
            stats["matched"] += 1
            commands = executions(
                [replace(a, start=i, end=i) for i, b in batches.items() for a in b]
            )
            for c in commands:
                if "git " not in c.command:
                    continue
                stats["contains_git_text"] += 1
                stats["visible_not_repository"] += int(
                    "not a git repository" in (c.stdout + c.stderr).lower()
                )
                if STATUS.fullmatch(c.command) and len(batches[c.start]) == 1:
                    stats["status_alone"] += 1
                    if c.exit_code is not None:
                        stats[f"status_exit_{c.exit_code}"] += 1
                    else:
                        (action,) = batches[c.start]
                        result = action.result
                        assert action.error and result["status"] == "rejected"
                        assert result["code"] in {"approval_denied", "run_restricted"}
                        stats["status_" + result["code"]] += 1
    return {"observed": counts, "unmatched": missing}


def intervals(folder):
    live = read(LIVE)
    out = {}
    for case, group in live["cases"].items():
        out[case] = {}
        for arm, row in group["rows"].items():
            path = folder / case / arm / "meter/turn-1.jsonl"
            assert sha(path) == row["meter"]
            data = calls_in_order(path)
            assert [r["ms"] for r in data] == row["request_ms"]
            gaps = [
                b["timing_ns"]["received"] - a["timing_ns"]["finished"]
                for a, b in itertools.pairwise(data)
            ]
            assert all(g >= 0 for g in gaps)
            out[case][arm] = {
                "request_ms": sum(row["request_ms"]),
                "outside_ms": row["outside_ms"],
                "between_requests_ms": [round(n / 1e6, 3) for n in gaps],
            }
    return out


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    p = argparse.ArgumentParser(description=__doc__)
    for k in ["root", "registration", "live", "output"]:
        p.add_argument(k, type=Path)
    args = p.parse_args()
    save(
        args.output,
        {
            "scope": "Demand for status checks in Git-backed D, not a new run or score. Substring counts include compound commands. Only visible text, no artifact expansion. Live gaps include client processing and all tool calls in a batch.",
            "panel": sha(PANEL),
            "live": sha(LIVE),
            "driver": sha(Path(__file__)),
            "historical": receipts(args.root, args.registration),
            "timing": intervals(args.live),
        },
    )
