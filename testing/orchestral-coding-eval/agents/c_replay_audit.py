"""Reconcile a complete local C replay against the last published test inventory."""

import argparse
import re
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha

DRIVER = HERE.parent / "practice/replay.py"
REFERENCE = HERE.parent / "reports/2026-12-24-policy-start-replays.json"


def inventory(rows):
    expected = [(f"C{i:02}", n) for i in range(1, 13) for n in range(1, 6)]
    keys = [(r["case"], r["repetition"]) for r in rows]
    if sorted(keys) != expected or any(type(n) is not int for _, n in keys):
        raise ValueError("missing or duplicated repetition")
    tests = {}
    for key, r in zip(keys, rows, strict=True):
        names = [c["test"] for c in r["checks"]]
        if (
            not names
            or len(names) != len(set(names))
            or tests.setdefault(key[0], names) != names
        ):
            raise ValueError("inconsistent checks")
    return tests


def confirm(text, name):
    records = [s for s in text.splitlines() if s.startswith(("test ", "running "))]
    return (
        len(records) == 3
        and records[:2] == ["running 1 test", f"test {name} ... ok"]
        and re.fullmatch(
            r"test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; \d+ filtered out; finished in .+",
            records[-1],
        )
        is not None
    )


def verify(folder, revision):
    previous = read(REFERENCE)
    rows = read(folder / "replays.json")
    if (
        not re.fullmatch(r"[a-f0-9]{40}", revision)
        or sha(DRIVER) != previous["driver"]
        or inventory(rows) != inventory(previous["rows"])
    ):
        raise ValueError("different inventory or driver")
    logs = {}
    for row in rows:
        if row["passed"] is not True:
            raise ValueError("scenario failed")
        for check in row["checks"]:
            test = check["test"]
            short = test.split("::")[-1]
            path = folder / f"{row['case']}-{row['repetition']}-{short}.log"
            if (
                check["ok"] is not True
                or type(check["ms"]) is not int
                or check["ms"] < 0
                or path.name in logs
                or path.is_symlink()
                or not confirm(path.read_text(), test)
            ):
                raise ValueError(f"unconfirmed single test {path.name}")
            logs[path.name] = sha(path)
    if set(logs) != set(previous["logs"]) or set(logs) != {
        p.name for p in folder.glob("*.log")
    }:
        raise ValueError("different log set")
    return {
        "scope": "Orch local C replay only. No live comparisons or task credit.",
        "revision": revision,
        "driver": sha(DRIVER),
        "auditor": sha(Path(__file__)),
        "reference": sha(REFERENCE),
        "evidence": sha(folder / "replays.json"),
        "logs": logs,
        "rows": rows,
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("root", type=Path)
    ap.add_argument("revision")
    ap.add_argument("output", type=Path)
    args = ap.parse_args()
    if args.output.exists():
        ap.error("use a fresh output path")
    save(args.output, verify(args.root, args.revision))
