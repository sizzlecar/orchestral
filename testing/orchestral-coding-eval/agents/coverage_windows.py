"""Estimate how much extra evidence 32-line test windows would put in search pages."""

import json
import re
import subprocess
import sys
from collections import Counter
from functools import cache
from pathlib import Path

from action_trace import EDITS, load, passing_tests
from exercise_receipts import read
from exercises import sha
from foreground_visibility import ROOT, cases, catalog_for
from poll_choice import wire

BASE = "3cef7ef8abb644cb7ff9a8eaaaf7f14a0569a907"


@cache
def original(path):
    if not re.fullmatch(r"[\w./-]+\.rs", path) or ".." in path or path.startswith("/"):
        raise ValueError("invalid public source")
    return subprocess.check_output(
        ["git", "show", f"{BASE}:{path}"], cwd=ROOT.parents[1]
    ).decode()


def present(group, columns):
    if "lines" in group:
        return {r[0] for r in group["lines"]}
    numbers = set()
    for row in group["rows"]:
        hit = dict(zip(columns, row, strict=True))
        n = hit["line_number"]
        numbers.update(
            range(
                n - len(hit.get("context_before", [])),
                n + len(hit.get("context_after", [])) + 1,
            )
        )
    return numbers


def measure(prior, recovery, transfer):
    receipt = ROOT / "reports/2026-12-24-foreground-nine.json"
    tasks = {}
    for part, d in (("prior", prior), ("transfer", transfer)):
        plan = read(d / "plan.json")
        catalog = read(catalog_for(ROOT, plan["catalog"]))
        if catalog["base_commit"] != BASE:
            raise ValueError("source drift")
        tasks.update({(part, t["id"]): t for t in catalog["tasks"]})
    totals = Counter()
    per_task = {}
    for (part, name, _, peer), folder, _, checks, turns in cases(
        prior, recovery, transfer, receipt
    ):
        if peer != "orch":
            continue
        targets = {v.rsplit("::", 1)[-1] for c in checks for v in c["fail_to_pass"]}
        stats = Counter()
        edited = False
        for turn in range(1, turns + 1):
            actions = load(folder, peer, turn, expand_artifacts=False)
            for a in actions:
                edited |= a.tool in EDITS
                if a.tool != "text_search":
                    continue
                page = a.result
                stats.update(searches=1, bytes=len(wire(page)))
                if b"nearby_test" not in wire(page):
                    continue
                stats.update(located=1)
                if edited:
                    stats.update(post_edit=1)
                    continue
                # Retrospective intersection only. No selection from future
                # events is possible when creating the original search page.
                later = {
                    test.rsplit("::", 1)[-1]
                    for command in actions
                    if command.start > a.start
                    and command.tool == "exec_command"
                    and not command.error
                    and command.result.get("exit_code") == 0
                    for test in passing_tests(command.result.get("stdout", ""))
                }
                extra = []
                for group in page["matches"]:
                    if isinstance(group, list):
                        group = dict(zip(page["file_columns"], group, strict=True))
                    for test in group.get("nearby_tests", []):
                        path = group["path"]
                        text = original(path)
                        for edit in tasks[part, name]["mutations"]:
                            if edit["path"] == path:
                                if text.count(edit["before"]) != 1:
                                    raise ValueError("ambiguous mutation")
                                text = text.replace(edit["before"], edit["after"])
                        start = test["line_number"]
                        lines = text.splitlines()[start - 1 : start + 31]
                        if not lines or "fn " + test["name"] + "(" not in lines[0]:
                            raise ValueError("misaligned declaration")
                        seen = present(group, page["match_columns"])
                        extra.append([path, start, lines])
                        target = test["name"] in targets
                        stats.update(windows=1, target_names=int(target))
                        if test["name"] in later:
                            stats.update(
                                later_pass_names=1, later_target_names=int(target)
                            )
                        for n, line in enumerate(lines, start):
                            stats.update(lines=1, repeated=int(n in seen))
                            if (
                                re.search(r"\bassert(?:_eq|_ne)?!", line)
                                and n not in seen
                            ):
                                stats.update(additional_assert_lines=1)
                if extra:
                    stats.update(window_bytes=len(wire(extra)), pages=1)
        totals.update(stats)
        per_task.setdefault(name, Counter()).update(stats)
    return {
        "scope": "Offline development estimate only. Initial fault snapshot before observed edit tools. 32-line windows may cross test boundaries. Name matches (including later passing in-line test names) are retrospective only. Assertion lines measure extra text, not behavioral verification or model tokens.",
        "receipt": sha(receipt),
        "totals": totals,
        "tasks": per_task,
    }


if __name__ == "__main__":
    print(json.dumps(measure(*map(Path, sys.argv[1:])), sort_keys=True, indent=2))
