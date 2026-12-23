"""Compare public D10 observations with the frozen broken source and submitted production code."""

import argparse
import re
import subprocess
from collections import Counter
from difflib import SequenceMatcher
from pathlib import Path

from action_trace import EDITS, load
from exercise_receipts import read
from exercise_stage import match_registration
from exercises import practice, save, sha
from session import regular_file


def returned_text(action):
    if action.error is not False or action.end is None:
        return ""
    result = action.result
    if action.tool == "file_read":
        return result.get("content", "")
    if action.tool == "exec_command":
        return result.get("stdout", "")
    if action.tool in ("read", "bash"):
        if isinstance(result.get("content"), list):
            return "\n".join(
                item.get("text", "")
                for item in result["content"]
                if item.get("type") == "text"
            )
        text = result.get("output", "")
        if action.tool == "read":
            text = re.sub(r"(?m)^\d+: ?", "", text)
        return text
    return ""


def context(actions, block):
    first = min(
        (
            a.start
            for a in actions
            if a.tool in EDITS and a.error is False and a.end is not None
        ),
        default=None,
    )
    if first is None:
        raise ValueError("missing edit boundary")
    return any(
        a.end is not None and a.end < first and block in returned_text(a)
        for a in actions
    )


def production(source):
    body, marker, _ = source.partition("#[cfg(test)]")
    if not marker or "fn classify(" not in body:
        raise ValueError("unexpected public module layout")
    return body.rstrip().splitlines()


def changes(original, submitted):
    edits = SequenceMatcher(None, original, submitted, autojunk=False).get_opcodes()
    return sum(j - i + end - start for tag, i, j, start, end in edits if tag != "equal")


def inspect(root, registration, details):
    plan = read(root / "plan.json")
    key = match_registration(plan, registration)
    source = read(details)
    order = [item for item in plan["order"] if item[0] == "D10"]
    if (
        key != source["registration"]
        or len(order) != 15
        or [r["order"] for r in source["rows"]] != order
    ):
        raise ValueError("missing or inconsistent public rotation")
    ((path, old, new),) = practice.TASKS["D10"]["edits"]
    base = practice.SUITE["revision"]
    original = subprocess.check_output(
        ["git", "show", f"{base}:{path}"], cwd=practice.REPO, text=True
    )
    if original.count(old) != 1:
        raise ValueError("invalid seed")
    broken = original.replace(old, new)
    block = "\n".join(production(broken))
    block = block[block.index("fn classify(") :]
    rows = []
    totals = {}
    for item in source["rows"]:
        entry = item["order"]
        arm = entry[2]
        folder = root / "-".join(map(str, entry))
        trial = folder / "turn-1"
        if (
            sha(trial / "delta.json") != item["delta"]
            or read(folder / "window.json")["order"] != entry
            or read(folder / "meter/manifest.json")["binary"]
            != plan["campaign"]["clients"][arm]
        ):
            raise ValueError("unmatched submission")
        delta = read(trial / "delta.json")
        if (path in delta) != item["modified_target"]:
            raise ValueError("inconsistent edit evidence")
        observed = context(load(folder, arm, 1), block)
        exact = False
        size = None
        if path in delta:
            f = trial / "files" / path
            if f.resolve() != f or sha(f) != delta[path]["sha256"]:
                raise ValueError("invalid submission digest")
            result = production(regular_file(f).decode())
            exact = result == production(original)
            size = changes(production(broken), result)
        stats = totals.setdefault(arm, Counter())
        stats.update(
            {
                "returned_before_first_edit": observed,
                "modified_target": item["modified_target"],
                "restored_production_source": exact,
                "passed_independent": item["passed"],
                "returned_but_failed": observed and not item["passed"],
            }
        )
        rows.append(
            {
                "order": entry,
                "returned": observed,
                "production_line_changes": size,
                "restored": exact,
                "passed": item["passed"],
                "different_missing": item["different_missing"],
            }
        )
    return {
        "scope": "Public D10 only. One successful read or command contains the contiguous seeded classifier before the first successful dedicated edit. No inference about model attention, shell edits or causality.",
        "registration": key,
        "base": base,
        "details": sha(details),
        "collector": sha(Path(__file__)),
        "counts": totals,
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "details", "destination"):
        parser.add_argument(name, type=Path)
    a = parser.parse_args()
    report = inspect(a.root.resolve(), a.registration, a.details)
    save(a.destination, report)
    print(report["counts"])
