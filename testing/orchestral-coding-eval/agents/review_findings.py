"""Check initial two-turn study notes against private evidence, without grading."""

import argparse
import json
from collections import Counter
from pathlib import Path

from redraft_study import PANELS, schedule
from review_packets import collect, read, sha

FINDINGS = ("supported", "pending", "missing")


def verify(note, packet, digest):
    if (
        note["packet_sha256"] != digest
        or not note["rationale"].strip()
        or len(packet["turns"]) != 2
        or len(packet["criteria"]) != 4
        or len(note["criteria"]) != 4
    ):
        raise ValueError("incomplete or stale review")
    flags = []
    for item, turn in zip(note["criteria"], (1, 2, 2, 2), strict=True):
        lines = packet["turns"][turn - 1]["answer"].splitlines()
        refs = item["lines"]
        if (
            item["finding"] not in FINDINGS
            or item["turn"] != turn
            or not refs
            or any(
                type(i) is not int
                or not 1 <= i <= len(lines)
                or not lines[i - 1].strip()
                for i in refs
            )
        ):
            raise ValueError("invalid criterion or evidence location")
        flags.append(item["finding"])
    return flags


def summarize(reviews):
    groups = Counter()
    counts = [Counter() for _ in range(4)]
    for flags in reviews:
        for criterion, flag in zip(counts, flags, strict=True):
            criterion[flag] += 1
        groups[
            "gap"
            if "missing" in flags
            else "unresolved"
            if "pending" in flags
            else "evidence_for_all"
        ] += 1
    return {
        "reviewed": len(reviews),
        **{key: groups[key] for key in ("gap", "unresolved", "evidence_for_all")},
        "criteria": [{key: c[key] for key in FINDINGS} for c in counts],
    }


def reconcile(root, private, report):
    plan = read(root / "plan.json")
    cases = PANELS[plan.get("panel", "original")]
    order = [list(row) for row in schedule(cases)]
    receipt = read(report)
    if (
        plan["cases"] != cases
        or plan["order"] != order
        or receipt["plan_digest"] != sha(root / "plan.json")
        or receipt["missing"]
        or len(receipt["attempts"]) != len(order)
    ):
        raise ValueError("require a completed registered study")
    entries = collect(root, cases, order, plan["clients"], plan["model"])
    index = read(private / "private-index.json")
    tags = {v["key"]: tag for tag, v in index.items()}
    if (
        len(tags) != len(entries)
        or len(index) != len(tags)
        or {f.stem for f in (private / "review").glob("*.json")} != set(index)
    ):
        raise ValueError("inconsistent review index")
    notes = {task: {} for task in cases}
    digests = {}
    for file in sorted(private.glob("*-first-pass.json")):
        task = file.name.removesuffix("-first-pass.json")
        if task not in cases:
            raise ValueError("unregistered task")
        notes[task] = read(file)
        digests[task] = sha(file)
    results = {task: [] for task in cases}
    for (packet, source), row in zip(entries, receipt["attempts"], strict=True):
        key = source["key"]
        tag = tags[key]
        path = private / "review" / f"{tag}.json"
        if (
            key != f"{row['task']}-{row['repetition']}-{row['arm']}"
            or source["delivered"] != row["delivered"]
            or sha(root / key / "result.json") != row["result_digest"]
            or index[tag] != {**source, "packet_sha256": sha(path)}
            or packet != read(path)
        ):
            raise ValueError("review packet does not match raw delivery")
        if source["delivered"]:
            task = packet["task"]
            if tag not in notes[task]:
                raise ValueError("missing review for a completed delivery")
            results[task].append(verify(notes[task].pop(tag), packet, sha(path)))
    if any(notes.values()):
        raise ValueError("unexpected, incomplete or misplaced attempt in notes")
    return {
        "scope": "Single assistant evidence review of delivered development answers. No independent adjudication or correctness scores. A gap takes precedence over unresolved items in the answer counts.",
        "receipt_sha256": sha(report),
        "private_notes_sha256": digests,
        "attempts": len(entries),
        "by_task": {name: summarize(rows) for name, rows in results.items()},
        "total": summarize([row for rows in results.values() for row in rows]),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("study", "private", "report"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    print(json.dumps(reconcile(args.study, args.private, args.report), indent=2))
