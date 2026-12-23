"""Build private D review material from the recorded native work, without scoring."""

import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path

import review_packets
from exercises import MAX_FILE, practice, sha, snapshot
from repair_review import turn as command_evidence
from review_packets import export, read
from session import regular_file
from workspace_trace import events


def delta(logs):
    """All changes since the initial tree, including deleted files and new files."""
    changes = {}
    for key, entry in read(logs / "delta.json").items():
        path = Path(key)
        if (
            not path.parts
            or path.is_absolute()
            or ".." in path.parts
            or path.as_posix() != key
        ):
            raise ValueError("invalid evidence path")
        if entry is None or set(entry) == {"link"}:
            # Never follow a candidate link, even inside the snapshot.
            changes[key] = entry
            continue
        if set(entry) != {"sha256", "mode"}:
            raise ValueError("unknown change")
        source = logs / "files" / path
        if source.lstat().st_size > MAX_FILE:
            raise ValueError("oversized file")
        data = regular_file(source)
        if hashlib.sha256(data).hexdigest() != entry["sha256"]:
            raise ValueError("mismatched candidate file")
        text = None
        if len(data) <= 1024 * 1024 and b"\0" not in data:
            try:
                text = data.decode()
            except UnicodeDecodeError:
                pass
        changes[key] = {**entry, "text": text}
    return changes


def initial(task):
    with tempfile.TemporaryDirectory() as tmp:
        workspace = Path(tmp).resolve() / "workspace"
        practice.prepare(task, workspace)
        return snapshot(workspace)[0]


def enrich(folder, task, visible, source, original):
    if read(folder / "initial.json") != original:
        raise ValueError("wrong starting tree")
    result = read(folder / "result.json")
    if task["id"] != visible["task"] or result["task"] != task["id"]:
        raise ValueError("wrong task")
    turns, provenance = [], []
    for i, (answer, turn) in enumerate(
        zip(visible["turns"], result["turns"], strict=True), 1
    ):
        body, trace = command_evidence(
            folder, result["client"], i, turn, set(), inspections=True
        )
        if body["prompt"] != answer["prompt"] or (
            answer["answer"] and body.get("answer") != answer["answer"]
        ):
            raise ValueError("inconsistent transcript")
        logs = folder / f"turn-{i}"
        meter = folder / "meter"
        writes = events(meter, i)
        turns.append(
            {
                **body,
                **answer,
                "violations": turn["violations"],
                "review": turn["review"],
                "workspace_events": writes,
                "changed_paths": read(logs / "changed.json"),
                "cumulative_delta": delta(logs),
            }
        )
        provenance.append(
            {
                **trace,
                "workspace": sha(meter / f"turn-{i}.workspace"),
                "session": sha(meter / f"turn-{i}.session"),
                "delta": sha(logs / "delta.json"),
                "changed": sha(logs / "changed.json"),
            }
        )
    return (
        {**visible, "turns": turns, "expected_turns": len(task["turns"])},
        {
            **source,
            "result": sha(folder / "result.json"),
            "initial": sha(folder / "initial.json"),
            "turns": provenance,
        },
    )


def collect(root, registered=None):
    root = root.resolve()
    plan = read(root / "plan.json")
    entries = review_packets.entries(root, registered)
    cases = plan.get("cases", practice.TASKS)
    originals = {}
    for visible, source in entries:
        name = visible["task"]
        task = cases[name]
        if name not in originals:
            originals[name] = initial(task)
        packet, index = enrich(
            root / source["key"], task, visible, source, originals[name]
        )
        yield packet, {**index, "plan": sha(root / "plan.json")}


def check(root, target, registered=None):
    """Rebuild packets from raw data before accepting any external notes."""
    index = read(target / "private-index.json")
    tags = {v["key"]: k for k, v in index.items()}
    folder = target / "review"
    if len(tags) != len(index) or {p.name for p in folder.iterdir()} != {
        k + ".json" for k in index
    }:
        raise ValueError("inconsistent private index")
    for packet, source in collect(root, registered):
        tag = tags.pop(source["key"])
        path = folder / f"{tag}.json"
        digest = sha(path)
        if index[tag] != {**source, "packet_sha256": digest} or read(path) != packet:
            raise ValueError("review evidence differs from original")
        yield tag, digest, packet, source
    if tags:
        raise ValueError("unexpected review packet")


def main():
    os.umask(0o077)
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("root", type=Path)
    ap.add_argument("target", type=Path)
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--registered", type=Path)
    args = ap.parse_args()
    if not args.check:
        export(list(collect(args.root, args.registered)), args.target)
        return
    attempts = turns = complete = recorded = 0
    for _, _, packet, source in check(args.root, args.target, args.registered):
        attempts += 1
        complete += source["delivered"]
        turns += len(packet["turns"])
        recorded += sum(t["trace"] is not None for t in source["turns"])
    print(
        json.dumps(
            {
                "scope": "Private packet integrity only. No human findings or correctness verdict.",
                "plan_sha256": sha(args.root / "plan.json"),
                "attempts": attempts,
                "delivered": complete,
                "recorded_turns": turns,
                "turns_with_readable_action_trace": recorded,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
