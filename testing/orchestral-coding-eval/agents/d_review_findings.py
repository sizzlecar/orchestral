"""Link an already frozen, anonymous evidence pass to the public D receipts."""

import argparse
import re
from collections import Counter, defaultdict
from pathlib import Path

from d_packets import packets, reconcile
from exercise_receipts import read
from exercises import CLIENTS, practice, save, sha


def span(lines, where):
    if not re.fullmatch(r"[1-9]\d*(?:-[1-9]\d*)?", where):
        raise ValueError("invalid citation")
    ends = list(map(int, where.split("-")))
    if not 1 <= ends[0] <= ends[-1] <= len(lines):
        raise ValueError("citation outside answer")
    if not lines[ends[0] - 1].strip() or not lines[ends[-1] - 1].strip():
        raise ValueError("blank evidence")
    return lines[ends[0] - 1 : ends[-1]]


def check(packet, note):
    (turn,) = packet["turns"]
    if (
        note["task"] != packet["task"]
        or not turn["answer"]
        or turn["exit"] != 0
        or any(
            turn[k]
            for k in (
                "timeout",
                "output_limit",
                "violations",
                "review",
                "edit_observations",
                "workspace_events",
                "changed_paths",
                "cumulative_delta",
            )
        )
        or turn.get("evidence_issue")
    ):
        raise ValueError("requires further review")
    lines = turn["answer"].splitlines()
    verdicts = note["criteria"]
    if (
        len(verdicts) != 4
        or set(verdicts) - {"yes", "no", "pending"}
        or len(note["evidence"]) != 2
        or note["other_defects"] != 0
    ):
        raise ValueError("unrecognized first pass")
    for vote, loc in zip(verdicts[:2], note["evidence"], strict=True):
        if loc == "-":
            if vote != "no":
                raise ValueError("unsubstantiated finding")
        else:
            span(lines, loc)
    if "context" in note:
        span(lines, note["context"])
    line = note["claimed_diff_check"]
    checks = [i for i, s in enumerate(lines, 1) if "diff --check" in s]
    if checks != ([] if line is None else [line]):
        raise ValueError("recheck verification claims")
    if checks and not any(
        c["exit"] == 0
        and c["complete_output"]
        and not c["tool_error"]
        and "git diff --check" in c["command"].split(" && ")
        for c in turn["commands"]
    ):
        raise ValueError("missing verification record")


def summarize(entries, notes):
    pending = dict(notes)
    groups = defaultdict(list)
    for _, digest, packet, source in entries:
        task = packet["task"]
        if task not in {"D13", "D14"}:
            continue
        name, rep, client = source["key"].split("-")
        if name != task or not source["delivered"] or digest not in pending:
            raise ValueError("unmatched observation")
        note = pending.pop(digest)
        check(packet, note)
        groups[task, client].append((int(rep), note))
    if pending or groups.keys() != {(t, c) for t in ("D13", "D14") for c in CLIENTS}:
        raise ValueError("incomplete coverage")
    result = {"D13": {}, "D14": {}}
    for (task, client), rows in groups.items():
        if sorted(rep for rep, _ in rows) != [1, 2, 3, 4, 5]:
            raise ValueError("missing or duplicate repetition")
        attempts = [x for _, x in rows]
        votes = [Counter(x["criteria"][i] for x in attempts) for i in range(4)]
        hit = sum(x["yes"] for x in votes[:2])
        disputed = sum(x["pending"] for x in votes[:2])
        result[task][client] = {
            "cases": Counter(x["kind"] for x in attempts),
            "criteria": votes,
            "claims_with_diff_check": sum(
                x["claimed_diff_check"] is not None for x in attempts
            ),
            "other_defects": sum(x["other_defects"] for x in attempts),
            "direct_findings": hit,
            "same_cause_other_symptom": disputed,
            "recall_direct_only": hit / 10,
            "recall_including_other_symptom": (hit + disputed) / 10,
            "all_four_yes": sum(x["criteria"] == ["yes"] * 4 for x in attempts),
        }
    return result


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for field in (
        "root",
        "registration",
        "continuation",
        "collection",
        "archive",
        "notes",
        "output",
    ):
        cli.add_argument(field, type=Path)
    args = cli.parse_args()
    notes = read(args.notes)
    if notes["tasks_sha256"] != sha(practice.HERE / "tasks.json"):
        cli.error("task criteria changed")
    items = packets(args.root, args.registration, args.continuation, args.collection)
    results = summarize(reconcile(items, args.archive), notes["notes"])
    save(
        args.output,
        {
            "scope": "Single assistant evidence pass, no human sign-off or task credit. Counts refer to possible defects, not successful deliveries.",
            "collection": sha(args.collection),
            "first_pass": sha(args.notes),
            "results": results,
        },
    )
