"""Reconcile long D tasks. Export private checkpoints for independent review."""

import argparse
import hashlib
import json
import re
from pathlib import Path

from action_trace import load
from meter import digest
from score import calls_in_order
from session import regular_file
from workspace_trace import SCRATCH

POINTS = (30, 60, 100)


def snapshots(rows, actions, *, interrupted=False):
    """Require proposal, native execution and returned result in this order."""
    ended = {}
    for action in actions:
        if not action.provider_id or action.end is None:
            raise ValueError("unconfirmed native tool result")
        key = digest(action.provider_id)
        if key in ended:
            raise ValueError("duplicate native call ID")
        ended[key] = action
    seen = set()
    pending = {}
    changes = {0: {}}
    previous_end = None
    for index, row in enumerate(rows, 1):
        point = row.get("progress", {})
        batch = point.get("results", [])
        # A side request may not carry the active tool exchange. Do not
        # consume the outstanding IDs or synthesize a count at this boundary.
        deferred = bool(
            pending
            and batch == []
            and row.get("calls") == []
            and row.get("call_digests") == []
            and row.get("status") == "completed"
            and row.get("delivered") is True
        )
        if (
            row["index"] != index
            or type(row.get("progress_ns")) is not int
            or row["progress_ns"] < 0
            or not isinstance(batch, list)
            or (
                not deferred
                and (len(batch) != len(pending) or set(batch) != pending.keys())
            )
            or type(point.get("count")) is not int
            or point["count"] != len(seen) + len(batch)
            or bool(batch) != ("changes" in point)
            or "error" in point
        ):
            raise ValueError("missing or inconsistent batch evidence")
        if deferred:
            continue
        for key in batch:
            if key not in ended or ended[key].tool != pending[key]:
                raise ValueError("unmatched native tool result")
            if previous_end is not None and ended[key].start < previous_end:
                raise ValueError("tool batches out of order")
        if batch:
            previous_end = max(ended[key].end for key in batch)
            seen.update(batch)
            changes[len(seen)] = point["changes"]
        keys = row.get("call_digests", [])
        pending = dict(zip(keys, row.get("calls", []), strict=True))
        if len(pending) != len(keys) or None in pending or seen.intersection(keys):
            raise ValueError("ambiguous provider proposals")
    if (
        not rows
        or ended.keys() != seen
        or (
            pending
            and not (
                interrupted
                and rows[-1].get("delivered") is False
                and rows[-1].get("status") == "completed"
                and rows[-1].get("calls")
            )
        )
    ):
        raise ValueError("missing terminal tool records")
    return changes


def checkpoint(folder, initial, changes, output=None):
    if not isinstance(changes, dict):
        raise TypeError("invalid checkpoint")
    # Recreate only inert, plain files in a new directory. Never materialize
    # links or apply the candidate's mode bits in the reviewer's environment.
    if output:
        output.mkdir(mode=0o700)
        (output / "initial.json").write_bytes(initial)
        output = output / "turn-1"
        output.mkdir()
    for key, entry in changes.items():
        path = Path(key)
        if (
            not path.parts
            or path.is_absolute()
            or ".." in path.parts
            or path.as_posix() != key
            or path.parts[0] in SCRATCH
        ):
            raise ValueError("invalid checkpoint path")
        if entry is None or (
            isinstance(entry, dict)
            and set(entry) == {"link"}
            and isinstance(entry["link"], str)
        ):
            continue
        if (
            not isinstance(entry, dict)
            or set(entry) != {"sha256", "mode"}
            or not re.fullmatch("[0-9a-f]{64}", entry["sha256"])
            or type(entry["mode"]) is not int
            or not 0 <= entry["mode"] <= 0o7777
        ):
            raise ValueError("invalid checkpoint metadata")
        blob = entry["sha256"]
        data = regular_file(folder / "meter" / "milestones" / blob)
        if hashlib.sha256(data).hexdigest() != blob:
            raise ValueError("checkpoint digest mismatch")
        if output:
            dest = output / "files" / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            with dest.open("xb") as stream:
                stream.write(data)
    raw = json.dumps(changes, sort_keys=True).encode()
    if output:
        (output / "delta.json").write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


def assess(folder, rows, actions, delivered, *, output=None):
    changes = snapshots(rows, actions, interrupted=not delivered)
    total = max(changes)
    points = []
    review = set()
    for at in POINTS:
        if at > total:
            point = {"status": "not_reached" if delivered else "unconfirmed"}
        elif at in changes:
            point = {"status": "recorded"}
            review.add(at)
        else:
            before = max(n for n in changes if n < at)
            after = min(n for n in changes if n > at)
            point = {"status": "within_batch", "before": before, "after": after}
            review.update([before, after])
        points.append({"at": at, **point})
    initial = regular_file(folder / "initial.json")
    if output:
        output.mkdir(mode=0o700)
    digests = {
        str(n): checkpoint(
            folder, initial, changes[n], output / str(n) if output else None
        )
        for n in sorted(review)
    }
    return {
        "results": total,
        "unconfirmed_final_proposals": len(rows[-1].get("calls", [])),
        "points": points,
        "initial_sha256": hashlib.sha256(initial).hexdigest(),
        "delta_sha256": digests,
        "capture_ns": sum(r["progress_ns"] for r in rows),
    }


def report(folder, client, rows, delivered):
    try:
        return assess(folder, rows, load(folder, client, 1), delivered)
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        return {
            "error": type(exc).__name__,
            "points": [{"at": at, "status": "unconfirmed"} for at in POINTS],
        }


def export(folder, rows, actions, dest):
    # Only reconciled campaign receipts may attest delivery.
    return assess(folder, rows, actions, False, output=dest)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("attempt", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    folder = args.attempt.resolve()
    meta = json.loads(regular_file(folder / "result.json"))
    if meta["task"] not in {"D17", "D18"} or len(meta["turns"]) != 1:
        parser.error("expected a single long D attempt")
    rows = calls_in_order(folder / "meter/turn-1.jsonl")
    print(
        json.dumps(export(folder, rows, load(folder, meta["client"], 1), args.output))
    )


if __name__ == "__main__":
    main()
