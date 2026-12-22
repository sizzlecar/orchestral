"""Prepare shuffled, pseudonymous answer packets for manual criterion review.

Only final visible text is eligible. Keep the private linkage file and any
unredacted task material with the local evaluator. Code changes, verification
and action constraints are checked separately.
"""

import argparse
import json
import os
import secrets
from pathlib import Path

from exercise_receipts import delivered, read
from exercises import practice, save, sha
from score import read_lines, tally


def final_text(client, raw):
    if client == "orch":
        return raw.strip()
    rows = [json.loads(line) for line in raw.splitlines() if line.strip()]
    if client == "pi":
        messages = [
            row["message"]
            for row in rows
            if row.get("type") == "message_end"
            and row["message"].get("role") == "assistant"
        ]
        if not messages or messages[-1].get("stopReason") != "stop":
            return ""
        return "\n".join(
            p["text"] for p in messages[-1]["content"] if p.get("type") == "text"
        ).strip()
    if client == "opencode":
        text = []
        finished = False
        for row in rows:
            kind = row.get("type")
            if kind == "step_start":
                text, finished = [], False
            elif kind == "text":
                text.append(row["part"]["text"])
            elif kind == "step_finish":
                finished = row["part"].get("reason") == "stop"
        return "\n".join(text).strip() if finished else ""
    raise ValueError("unknown native client")


def collect(root, cases, order, clients, model):
    sessions, seen, versions = set(), set(), set()
    entries = []
    for name, rep, arm in order:
        task = cases[name]
        key = f"{name}-{rep}-{arm}"
        folder = root / key
        result = read(folder / "result.json")
        meter = folder / "meter"
        manifest = read(meter / "manifest.json")
        actual = "orch" if arm == "baseline" else arm
        if (
            result["task"] != name
            or result["client"] != actual
            or result.get("arm", actual) != arm
            or manifest["client"] != actual
            or manifest["model"] != model
            or manifest["binary"] != clients[arm]
            or not manifest["session"]
            or manifest["session"] in sessions
        ):
            raise ValueError("unverified client, session or task")
        sessions.add(manifest["session"])
        usage = tally(meter, len(result["turns"]), model, seen)
        versions.update(usage["versions"])
        if usage != result["usage"] or usage["issues"] or len(versions) != 1:
            raise ValueError("cannot reconcile raw metering")
        ok = delivered(folder, task, result)
        transcript, digests = [], []
        for i, turn in enumerate(result["turns"], 1):
            output = folder / f"turn-{i}" / "stdout.txt"
            digests.append(sha(output))
            rows = read_lines(meter / f"turn-{i}.jsonl")
            visible = rows and rows[-1].get("delivered") and turn["exit_code"] == 0
            answer = final_text(actual, output.read_text()) if visible else ""
            if visible and not answer:
                raise ValueError("claimed delivery without visible final text")
            transcript.append(
                {"prompt": practice.prompt(task, i), "answer": answer or None}
            )
        packet = {"task": name, "turns": transcript, "criteria": task["criteria"]}
        entries.append((packet, {"key": key, "raw_sha256": digests, "delivered": ok}))
    return entries


def export(entries, target):
    target.mkdir(mode=0o700)
    folder = target / "review"
    folder.mkdir()
    secrets.SystemRandom().shuffle(entries)
    index = {}
    for packet, source in entries:
        tag = secrets.token_hex(12)
        path = folder / f"{tag}.json"
        save(path, packet)
        index[tag] = {**source, "packet_sha256": sha(path)}
    save(target / "private-index.json", index)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    meta = read(args.root / "plan.json")
    if "cases" in meta:
        from redraft_study import CASES, schedule

        if meta["cases"] != CASES or meta["order"] != [list(row) for row in schedule()]:
            raise ValueError("inconsistent development design")
        entries = collect(
            args.root, CASES, meta["order"], meta["clients"], meta["model"]
        )
    else:
        from exercise_receipts import collect as reconcile

        if meta.get("holdout") is not None:
            raise ValueError("keep sealed tasks out of public review tooling")
        audit = reconcile(args.root)
        if not audit["metering_complete"]:
            raise ValueError("incomplete receipts")
        first, *_ = meta["order"]
        model = read(args.root / "-".join(map(str, first)) / "meter/manifest.json")[
            "model"
        ]
        entries = collect(
            args.root, practice.TASKS, meta["order"], audit["clients"], model
        )
    export(entries, args.output)


if __name__ == "__main__":
    main()
