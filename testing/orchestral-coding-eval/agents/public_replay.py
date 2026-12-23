"""Check original and resumed public trial identities before independent replay."""

import hashlib
import json

from d_meter_suffix import INCIDENT, STOP
from exercise_receipts import read
from exercise_stage import match_registration
from exercises import plan, practice, sha


def original_trial(root, folder, position):
    # Storage recovery links retained attempts to the original campaign.
    # Resolve only that top-level reference. The overlay still rejects links
    # in every submitted file and its parent directories.
    if not folder.is_symlink():
        return folder
    target = folder.resolve(strict=True)
    recovery = read(root / "recovery.json")
    if (
        position in recovery["pending"]
        or target.name != folder.name
        or target.parent.parent != root.parent
        or sha(target.parent / "plan.json") != recovery["original_plan"]
    ):
        raise ValueError("unexpected recovered directory")
    return target


def schedule(root, registration, continuation, name):
    root = root.resolve(strict=True)
    suffix = root.with_name(root.name + "-suffix")
    meta = read(root / "plan.json")
    handoff = read(continuation)
    if (
        name not in practice.TASKS
        or meta["holdout"]
        or match_registration(meta, registration) != handoff["registration"]
        or handoff != read(suffix / "continuation.json")
        or handoff["prior"] != sha(root / "recovery.json")
        or read(root / "recovery.json")["original_plan"] != sha(root / "plan.json")
        or meta["tasks"] != sha(practice.HERE / "tasks.json")
        or list(map(tuple, meta["order"])) != plan(list(practice.TASKS.values()), 5)
    ):
        raise ValueError("unexpected practice registration")
    previous = []
    selected = []
    for position, entry in enumerate(meta["order"]):
        key = "-".join(map(str, entry))
        resumed = position in handoff["pending"]
        folder = (suffix if resumed else root) / key
        if not resumed:
            previous.append(sha(folder / "result.json"))
        if entry[0] != name:
            continue
        other = (root if resumed else suffix) / key
        result = read(folder / "result.json")
        timing = folder / "window.json"
        if position == STOP and handoff["incident"] == INCIDENT:
            # This issued failure stopped before a window was written.
            # Retain its recorded delta for diagnostics, without imputing time.
            if (
                timing.exists()
                or timing.is_symlink()
                or result["status"] != "agent_error"
                or sha(folder / "meter/turn-1.jsonl") != INCIDENT
            ):
                raise ValueError("changed incident")
        else:
            window = read(timing)
            if window["position"] != position or window["order"] != entry:
                raise ValueError("wrong observation window")
        if (
            other.exists()
            or other.is_symlink()
            or result["task"] != name
            or result["client"] != entry[2]
        ):
            raise ValueError("inconsistent or repeated trial")
        selected.append((entry, original_trial(root, folder, position), result))
    if (
        len(selected) != 15
        or len(previous) != handoff["retained"]
        or hashlib.sha256(json.dumps(previous).encode()).hexdigest()
        != handoff["results"]
    ):
        raise ValueError("changed results or missing attempts")
    return selected
