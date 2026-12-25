"""Sealed repair diagnostics. Never publish source, test names, commands or paths."""

import argparse
import difflib
import os
import re
import tempfile
from collections import Counter
from dataclasses import replace
from pathlib import Path

import holdout_checks
from action_trace import EDITS, executions, load
from b_verification import REPORTS, collect, positive_count
from exercises import HOLDOUT, holdout, practice, save, sha
from holdout_batch import GRADER
from response_rounds import matched, read
from score import calls_in_order

PRIOR = REPORTS / "2026-12-24-b-verification.json"


def markers(before, after):
    """Keep distinctive original lines in or within two lines of each changed span."""
    old, new = before.splitlines(), after.splitlines()
    count = Counter(s.strip() for s in old)
    regions = []
    for tag, start, end, _, _ in difflib.SequenceMatcher(
        None, old, new, autojunk=False
    ).get_opcodes():
        if tag == "equal":
            continue
        regions.append(
            {
                s.strip()
                for s in old[max(0, start - 2) : end + 2]
                if len(s.strip()) >= 12 and count[s.strip()] == 1
            }
        )
    return regions


def observed_lines(path, actions, runs, boundary):
    chunks = []
    for a in actions:
        if (
            a.start >= boundary
            or a.error is not False
            or a.tool not in ("read", "file_read")
        ):
            continue
        arg = a.args.get("path") or a.args.get("filePath") or ""
        if arg not in (path, "./" + path) and not arg.endswith("/" + path):
            continue
        text = a.result.get("content", a.result.get("output"))
        if isinstance(text, list):
            text = "\n".join(t.get("text", "") for t in text if t.get("type") == "text")
        if isinstance(text, str):
            chunks.append(text)
    for r in runs:
        if (
            r.end
            and r.end < boundary
            and r.exit_code == 0
            and not r.tool_error
            and path in r.command
        ):
            chunks.append(r.stdout)
    lines = {s.strip() for chunk in chunks for s in chunk.splitlines()}
    return lines | {re.sub(r"^\d+[:|]\s*", "", s) for s in lines}


def covers(regions, lines):
    return bool(regions) and all(
        len(group) >= 2 and group <= lines for group in regions
    )


def trace(folder, arm, regions):
    native = load(folder, arm, 1, expand_artifacts=False)
    rows = calls_in_order(folder / "meter/turn-1.jsonl")
    actions = [
        replace(a, start=i, end=i)
        for i, (_, _, batch) in enumerate(matched(rows, native), 1)
        for a in batch
    ]
    edits = [a.start for a in actions if a.tool in EDITS and a.error is False]
    if not edits:
        return Counter(no_confirmed_edit=1)
    runs = executions(actions)
    hits = sum(
        covers(groups, observed_lines(path, actions, runs, min(edits)))
        for path, groups in regions.items()
    )
    between = [r for r in runs if min(edits) < r.start and r.end and r.end < max(edits)]
    return Counter(
        both_regions_before_edit=int(hits == 2),
        positive_after=int(
            any(positive_count(r) for r in runs if r.start > max(edits))
        ),
        positive_between=int(any(positive_count(r) for r in between)),
        nonzero_between=int(any(r.exit_code not in (None, 0) for r in between)),
    )


def subset(folder, task, turn, changes, selected):
    # Run only the original trusted independent grader, in its normal sandbox.
    # Construct a new delta without touching the submitted files or receipts.
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        for path in selected:
            file = turn / "files" / path
            if (
                not file.is_relative_to(turn / "files")
                or file.resolve() != file
                or sha(file) != changes[path]["sha256"]
            ):
                raise ValueError("invalid submitted file")
            dest = root / "files" / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(file.read_bytes())
        save(root / "delta.json", {p: changes[p] for p in selected})
        result = holdout_checks.grade(folder, task, root)
    return {k: result[k] for k in ("behavior", "checked", "exit", "failed_or_missing")}


def analyze(original, repairs, initial, private, folder):
    prior = read(PRIOR)
    current = collect(original, repairs, initial, private)
    expected = prior.pop("sources")
    actual = current.pop("sources")
    if (
        prior != current
        or set(expected) != set(actual)
        or sha(Path(holdout_checks.__file__)) != GRADER
    ):
        raise ValueError("unconfirmed sealed panel")
    catalog = holdout(folder)
    plan = read(repairs / "plan.json")
    if plan["holdout"] != HOLDOUT:
        raise ValueError("different lock")
    panel = read(private)["attempts"][:120]
    multi = []
    distribution = Counter()
    for row in panel:
        if not row["delivery"] or not row["verification"]["behavior"]:
            continue
        files = read(directory(repairs, row) / "turn-1/delta.json")
        distribution[len(files)] += 1
        if len(files) == 2:
            multi.append((row, files))
    if len(multi) != 1:
        raise ValueError("expected a unique two-file positive control")
    winner, files = multi[0]
    task = catalog[winner["task"]]
    if task["mode"] != "repair":
        raise ValueError("unexpected task")
    turn = directory(repairs, winner) / "turn-1"
    paths = sorted(files)
    checks = [
        subset(folder, task, turn, files, keys)
        for keys in ([], paths[:1], paths[1:], paths)
    ]
    reference = winner["verification"]
    if checks[-1] != {k: reference[k] for k in checks[-1]} or any(
        c["checked"] != reference["checked"] for c in checks
    ):
        raise ValueError("inconsistent verifier run")
    repo = folder / task["source"].split("/")[-1]
    regions = {
        p: markers(
            practice.git(repo, "show", task["revision"] + ":" + p).decode(),
            (turn / "files" / p).read_text(),
        )
        for p in paths
    }
    group = Counter()
    for row in panel:
        if row["task"] != task["id"]:
            continue
        group["attempts"] += 1
        if not row["delivery"]:
            group["undelivered"] += 1
            continue
        root = directory(repairs, row)
        observed = trace(root, row["client"], regions)
        group.update(observed)
        verdict = row["verification"]
        if "violation" in verdict:
            group["scope_rejected"] += 1
        elif not verdict["behavior"]:
            group["failed"] += 1
            group["positive_after_but_failed"] += observed["positive_after"]
            changed = set(read(root / "turn-1/delta.json"))
            group["failed_single_file_subset"] += int(
                len(changed) == 1 and changed < set(files)
            )
        else:
            group["passed"] += 1
            group["passed_after_intervening_positive"] += observed["positive_between"]
    return {
        "scope": "Historical sealed local repairs only. All successful two-file submissions. Compare archived native observations before the first successful dedicated edit in delivered attempts of the same task. Distinctive source lines in a tool record cannot prove model attention. Subset checks apply to this submission alone and never alter scores.",
        "prior": sha(PRIOR),
        "driver": sha(Path(__file__)),
        "grader": GRADER,
        "updated_sources": {s: actual[s] for s in actual if expected[s] != actual[s]},
        "delivered_behavior_pass_by_file_count": distribution,
        "cohort": group,
        "original": checks[0],
        "single_file_controls": checks[1:3],
        "full": checks[-1],
    }


def directory(repairs, row):
    return repairs / f"{row['task']}-{row['repetition']}-{row['client']}"


if __name__ == "__main__":
    os.umask(0o077)
    ap = argparse.ArgumentParser(description=__doc__)
    for field in ("original", "repairs", "initial", "private", "folder", "out"):
        ap.add_argument(field, type=Path)
    args = vars(ap.parse_args())
    output = args.pop("out")
    if output.exists():
        ap.error("choose a new output")
    try:
        save(output, analyze(**{k: p.resolve() for k, p in args.items()}))
    except Exception as exc:  # noqa: BLE001 - never print sealed data
        raise SystemExit(f"sealed audit failed ({type(exc).__name__})") from None
