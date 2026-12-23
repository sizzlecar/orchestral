"""Reconcile two independent reviews against private, rebuilt engineering packets."""

import argparse
import json
import os
from collections import Counter
from pathlib import Path

from exercises import save, sha
from practice_review import check

FINDINGS = ("pass", "fail", "pending")


def reference(packet, ref):
    """One-based turn, JSON keys or zero-based array offsets, and optional text line."""
    turn = ref["turn"]
    path = ref["path"]
    if (
        type(turn) is not int
        or not 1 <= turn <= len(packet["turns"])
        or not isinstance(path, list)
        or not path
    ):
        raise ValueError("missing evidence location")
    if path[0] not in {
        "answer",
        "commands",
        "inspections",
        "edit_observations",
        "workspace_events",
        "changed_paths",
        "cumulative_delta",
        "violations",
        "exit",
        "timeout",
        "output_limit",
    }:
        raise ValueError("cite an observation, not the instruction")
    value = packet["turns"][turn - 1]
    for step in path:
        if (
            isinstance(value, dict)
            and isinstance(step, str)
            and step in value
            or isinstance(value, list)
            and type(step) is int
            and 0 <= step < len(value)
        ):
            value = value[step]
        else:
            raise ValueError("invalid evidence reference")
    if isinstance(value, str):
        line = ref.get("line")
        lines = value.splitlines()
        if (
            type(line) is not int
            or not 1 <= line <= len(lines)
            or not lines[line - 1].strip()
        ):
            raise ValueError("cite a nonempty line")
    elif "line" in ref or value is None or isinstance(value, (dict, list)) and value:
        raise ValueError("cite a concrete value or empty change set")
    return turn


def evaluate(note, digest, packet):
    count = packet["expected_turns"]
    if (
        note["packet_sha256"] != digest
        or len(packet["criteria"]) != 4
        or len(note["criteria"]) != 4
        or len(note["constraints"]) != count
        or len(packet["turns"]) != count
    ):
        raise ValueError("stale or incomplete review")
    flags = []
    for i, item in enumerate(note["criteria"] + note["constraints"]):
        verdict = item["finding"]
        refs = item["evidence"]
        if (
            verdict not in FINDINGS
            or not item["reason"].strip()
            or not isinstance(refs, list)
            or not refs
        ):
            raise ValueError("unsubstantiated review")
        turns = {reference(packet, ref) for ref in refs}
        if i >= 4 and i - 3 not in turns:
            raise ValueError("the reviewed turn needs its own evidence")
        flags.append(verdict)
    return flags


def outcome(first, second):
    if first is None or second is None:
        return "unreviewed"
    if first != second:
        return "disputed"
    if "pending" in first:
        return "pending"
    if "fail" in first:
        return "agreed_gap"
    return "agreed_supported"


def reconcile(entries, sheets):
    if len(sheets) > 2:
        raise ValueError("expected at most two independent reviewers")
    names = {s["reviewer"].strip().casefold() for s in sheets}
    if "" in names or len(names) != len(sheets):
        raise ValueError("missing or duplicate reviewer")
    remaining = [dict(s["reviews"]) for s in sheets]
    result = {}
    for tag, digest, packet, source in entries:
        flags = [None, None]
        if not source["delivered"]:
            status = "undelivered"
        else:
            for i, rows in enumerate(remaining):
                if tag in rows:
                    flags[i] = evaluate(rows.pop(tag), digest, packet)
            status = outcome(*flags)
            if status == "agreed_supported" and any(
                t.get("evidence_issue") or t["violations"] for t in packet["turns"]
            ):
                status = "pending"
        if source["key"] in result:
            raise ValueError("attempt reviewed twice")
        result[source["key"]] = {
            "packet_sha256": digest,
            "result_sha256": source["result"],
            "status": status,
            "findings": flags,
        }
    if not result or any(remaining):
        raise ValueError("unknown, ineligible or empty attempt set")
    return result


def unique(items):
    data = dict(items)
    if len(data) != len(items):
        raise ValueError("duplicate review key")
    return data


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "packets", "private_output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("sheet", type=Path, nargs="*")
    parser.add_argument("--registered", type=Path)
    args = parser.parse_args()
    if args.private_output.exists():
        parser.error("use a fresh private output file")
    sheets = [json.loads(p.read_text(), object_pairs_hook=unique) for p in args.sheet]
    results = reconcile(check(args.root, args.packets, args.registered), sheets)
    summary = {
        "scope": "Content and turn constraints only. Reviewer identity, independent tests and safety still require separate verification. No task or release verdict.",
        "plan_sha256": sha(args.root / "plan.json"),
        "sheet_sha256": [sha(p) for p in args.sheet],
        "attempts": len(results),
        "status": dict(sorted(Counter(r["status"] for r in results.values()).items())),
    }
    save(args.private_output, {**summary, "private": results})
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
