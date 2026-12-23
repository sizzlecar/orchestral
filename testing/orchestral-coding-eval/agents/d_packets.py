"""Produce private, shuffled review packets for the recovered public D collection."""

import argparse
import os
import re
from collections import Counter
from pathlib import Path

import practice_review
import review_packets
from exercise_receipts import delivered, read
from exercises import plan, practice, save, sha
from public_replay import schedule
from score import calls_in_order


def bound_rows(collection, registration, continuation):
    report = read(collection)
    expected = plan(list(practice.TASKS.values()), 5)
    if (
        len(report["rows"]) != len(expected)
        or len(expected) != 300
        or report["registration"] != sha(registration)
        or report["continuation"] != sha(continuation)
        or [tuple(r["order"]) for r in report["rows"]] != list(map(tuple, expected))
        or len({r["result"] for r in report["rows"]}) != 300
        or report["turns"] != sum(r["turns"] for r in report["rows"])
    ):
        raise ValueError("unbound collection")
    return {tuple(r["order"]): r for r in report["rows"]}


def packets(root, registration, continuation, collection):
    catalog = bound_rows(collection, registration, continuation)
    campaign = read(root / "plan.json")["campaign"]
    seen = set()
    for name, task in practice.TASKS.items():
        initial = practice_review.initial(task)
        for order, folder, result in schedule(root, registration, continuation, name):
            entry = catalog.pop(tuple(order))
            completed = delivered(folder, task, result)
            manifest = read(folder / "meter/manifest.json")
            arm = order[2]
            if (
                entry["result"] != sha(folder / "result.json")
                or entry["status"] != result["status"]
                or entry["delivered"] is not completed
                or entry["turns"] != len(result["turns"])
                or manifest["client"] != arm
                or manifest["binary"] != campaign["clients"][arm]
                or manifest["model"] != campaign["model"]
                or not manifest["session"]
                or manifest["session"] in seen
            ):
                raise ValueError("inconsistent evidence or session reuse")
            seen.add(manifest["session"])
            turns = []
            digests = []
            for i, turn in enumerate(result["turns"], 1):
                output = folder / f"turn-{i}" / "stdout.txt"
                digests.append(sha(output))
                rows = calls_in_order(folder / "meter" / f"turn-{i}.jsonl")
                answer = review_packets.visible_answer(arm, turn, rows, output, task)
                turns.append(
                    {"prompt": practice.prompt(task, i), "answer": answer or None}
                )
            packet = {"task": name, "criteria": task["criteria"], "turns": turns}
            source = {
                "key": "-".join(map(str, order)),
                "raw_sha256": digests,
                "delivered": completed,
            }
            yield practice_review.enrich(folder, task, packet, source, initial)
    if catalog:
        raise ValueError("missing submission")


def stream(target, output):
    # Large transcripts stay on disk. Random tags carry no schedule information.
    import secrets

    output.mkdir(mode=0o700)
    folder = output / "review"
    folder.mkdir()
    index = {}
    for packet, source in target:
        tag = secrets.token_hex(12)
        file = folder / f"{tag}.json"
        if file.exists():
            raise ValueError("duplicate pseudonym")
        save(file, packet)
        index[tag] = {**source, "packet_sha256": sha(file)}
    save(output / "private-index.json", index)


def reconcile(entries, output):
    folder = output / "review"
    index = read(output / "private-index.json")
    tags = {r["key"]: tag for tag, r in index.items()}
    if (
        len(index) != len(tags)
        or any(not re.fullmatch("[a-f0-9]{24}", tag) for tag in index)
        or {p.name for p in folder.iterdir()} != {k + ".json" for k in index}
    ):
        raise ValueError("unmatched review files")
    for packet, source in entries:
        tag = tags.pop(source["key"])
        path = folder / (tag + ".json")
        if (
            path.is_symlink()
            or index[tag] != {**source, "packet_sha256": sha(path)}
            or read(path) != packet
        ):
            raise ValueError("review material changed")
        yield tag, sha(path), packet, source
    if tags:
        raise ValueError("unexpected packet")


def check(entries, output):
    summary = Counter()
    for _, _, packet, source in reconcile(entries, output):
        summary.update(
            attempts=1, delivered=int(source["delivered"]), turns=len(packet["turns"])
        )
        for turn in packet["turns"]:
            summary.update(
                answers=int(bool(turn["answer"])),
                missing_trace=int(bool(turn.get("evidence_issue"))),
            )
    return summary


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "registration", "continuation", "collection", "output"):
        cli.add_argument(arg, type=Path)
    cli.add_argument("--check", action="store_true")
    args = vars(cli.parse_args())
    validate = args.pop("check")
    dest = args.pop("output")
    entries = packets(**args)
    if validate:
        print(check(entries, dest))
    else:
        stream(entries, dest)
