"""Count rejected batches after a denial in public D. No transcript replay."""

import argparse
from collections import Counter
from itertools import groupby
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercises import save, sha


def rejected_batches(actions):
    denied = False
    for _, group in groupby(actions, key=lambda a: a.start):
        batch = list(group)
        codes = [a.result.get("code") if a.error else None for a in batch]
        if "run_restricted" in codes:
            if not denied or set(codes) != {"run_restricted"}:
                raise ValueError(
                    "restriction without prior denial or partial rejection"
                )
            yield [a.tool for a in batch]
        denied |= "approval_denied" in codes


def panel(root, collection):
    index = [r for r in read(collection)["rows"] if r["order"][2] == "orch"]
    expected = {(f"D{i:02d}", j, "orch") for i in range(1, 21) for j in range(1, 6)}
    if len(index) != 100 or {tuple(r["order"]) for r in index} != expected:
        raise ValueError("incomplete D panel")
    bases = [root, root.with_name(root.name + "-suffix")]
    calls = Counter()
    mixed = turns = 0
    rows = []
    for row in index:
        key = "-".join(map(str, row["order"]))
        (folder,) = [base / key for base in bases if (base / key).exists()]
        if sha(folder / "result.json") != row["result"]:
            raise ValueError("trial receipt mismatch")
        for turn in range(1, row["turns"] + 1):
            turns += 1
            batches = list(rejected_batches(load(folder, "orch", turn)))
            if batches:
                rows.append({"order": row["order"], "turn": turn, "batches": batches})
            for names in batches:
                calls.update(names)
                mixed += int(
                    "exec_command" in names
                    and bool({"file_read", "file_search"} & set(names))
                )
    return {
        "scope": "Public D Orch only. Count proposals rejected in full after a prior denial in the same run. No estimate of saved requests or task credit.",
        "collection": sha(collection),
        "analysis": sha(Path(__file__)),
        "turns": turns,
        "affected_turns": len(rows),
        "batches": sum(len(row["batches"]) for row in rows),
        "mixed_exec_read_batches": mixed,
        "calls": dict(calls),
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "collection", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    report = panel(args.root, args.collection)
    save(args.output, report)
    print({k: v for k, v in report.items() if k != "rows"})
