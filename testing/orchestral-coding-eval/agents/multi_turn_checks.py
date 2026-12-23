"""Replay each observed turn of D19 or D20 outside both measured directories."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import rust_checks
from diagnosis_sensitivity import clean_root
from exercise_receipts import delivered, read
from exercise_stage import match_registration
from exercises import plan, practice, save, sha, snapshot
from holdout_checks import overlay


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
        name not in ("D19", "D20")
        or meta["holdout"]
        or match_registration(meta, registration) != handoff["registration"]
        or handoff != read(suffix / "continuation.json")
        or handoff["prior"] != sha(root / "recovery.json")
        or read(root / "recovery.json")["original_plan"] != sha(root / "plan.json")
        or meta["tasks"] != sha(practice.HERE / "tasks.json")
        or list(map(tuple, meta["order"])) != plan(list(practice.TASKS.values()), 5)
    ):
        raise ValueError("unexpected multi-turn registration")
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
        window = read(folder / "window.json")
        result = read(folder / "result.json")
        if (
            other.exists()
            or other.is_symlink()
            or window["position"] != position
            or window["order"] != entry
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


def validate_paths(changes):
    for path in changes:
        if (
            not (
                (
                    path.startswith(str(rust_checks.PACKAGE / "src") + "/")
                    and path.endswith(".rs")
                )
                or path.endswith(".md")
            )
            or ".." in Path(path).parts
            or Path(path).is_absolute()
        ):
            raise ValueError("unexpected change requires separate scope review")


def warm(task, template):
    # Cache third-party dependencies only. The writable sandbox for each
    # candidate is discarded in full before the next snapshot is copied in.
    with clean_root(template) as root:
        practice.prepare(task, root)
        initial = snapshot(root)[0]
        sandbox = rust_checks.Sandbox(root)
        for cmd in (["test", "--locked", "--no-run"], ["build", "--locked"], ["clean"]):
            code, _, _ = sandbox.run(
                "cargo", *cmd, "--offline", "-p", rust_checks.PACKAGE.name, timeout=360
            )
            if code:
                raise ValueError("cannot prepare dependencies")
        if snapshot(root)[0] != initial:
            raise ValueError("preparation changed the template")
        root.rename(template)
    return initial


def inspect_turn(template, initial, name, attempt, turn, dest):
    logs = attempt / f"turn-{turn}"
    delta = logs / "delta.json"
    validate_paths(read(delta))
    if shutil.disk_usage(dest.parent).free < 6 * 2**30:
        raise ValueError("insufficient space for independent replay")
    with clean_root(template) as root:
        subprocess.run(["/bin/cp", "-pcR", template, root], check=True, timeout=90)
        if snapshot(root)[0] != initial:
            raise ValueError("workspace differs before replay")
        overlay(root, logs)
        dest.mkdir()
        evidence = rust_checks.inspect(root, name, turn, dest)
        if (
            f"Compiling {rust_checks.PACKAGE.name} v"
            not in (dest / "cargo.log").read_text()
        ):
            raise ValueError("missing fresh build")
        save(
            dest / "checks.json",
            {
                **evidence,
                "task": name,
                "turn": turn,
                "delta": sha(delta),
                "logs": {f.name: sha(f) for f in sorted(dest.glob("*.log"))},
                "driver": sha(Path(rust_checks.__file__)),
            },
        )
    return {"verified": evidence["verified"], "receipt": sha(dest / "checks.json")}


def observations(expected, results, normal):
    if not 0 < len(results) <= expected:
        raise ValueError("unexpected number of turns")
    complete = len(results) == expected and all(r["verified"] is True for r in results)
    return {
        "missing": expected - len(results),
        "all_turns_verified": complete,
        "delivered_and_verified": normal and complete,
    }


def review(root, registration, continuation, name, output):
    selected = schedule(root, registration, continuation, name)
    task = practice.TASKS[name]
    output.mkdir()
    rows = []
    with tempfile.TemporaryDirectory(prefix="multi-turn-") as tmp:
        template = Path(tmp).resolve() / "workspace"
        initial = warm(task, template)
        for entry, attempt, result in selected:
            if read(attempt / "initial.json") != initial:
                raise ValueError("different initial workspace")
            normal = bool(delivered(attempt, task, result))
            checks = []
            for turn in range(1, len(result["turns"]) + 1):
                dest = output / f"{attempt.name}-{turn}"
                checks.append(
                    inspect_turn(template, initial, name, attempt, turn, dest)
                )
                print(dest.name, checks[-1]["verified"], flush=True)
            rows.append(
                {
                    "order": entry,
                    "result": sha(attempt / "result.json"),
                    "delivered": normal,
                    "turns": checks,
                    **observations(len(task["turns"]), checks, normal),
                }
            )
    save(
        output / "observations.json",
        {
            "scope": "Turn-by-turn behavior and delivery only. Awaiting native session, claims, tests, documentation and scope review.",
            "registration": sha(registration),
            "continuation": sha(continuation),
            "driver": sha(Path(__file__)),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "continuation", "output"):
        cli.add_argument(key, type=Path)
    cli.add_argument("name", choices=("D19", "D20"))
    review(**vars(cli.parse_args()))
