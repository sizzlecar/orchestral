"""Reconstruct rejected public D patches and verify the first failed hunk independently."""

import argparse
import os
import re
import tempfile
from collections import defaultdict
from pathlib import Path

from action_trace import load
from directory_rejections import report
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from late_patch_replay import long_cases, multi_cases, report_row
from patch_context_replay import hunks, parts, positions
from public_replay import schedule

FAILURE = re.compile(r"'(.+)': update hunk ([0-9]+) did not match the current file")


def conflict(a):
    return (
        a.tool == "apply_patch"
        and a.error
        and a.result.get("code") == "patch_conflict"
        and FAILURE.fullmatch(a.result["message"]) is not None
    )


def first_mismatch(batch):
    for key, (_, body) in parts(batch["patch"]).items():
        current = batch["input"][key].removesuffix("\n").split("\n")
        for index, (old, new) in enumerate(hunks(body), 1):
            if not old or old == new:
                raise ValueError("expected a sequential replacement")
            matches = list(positions(current, old, 0))
            if not matches:
                return key, index, current, old
            if len(matches) > 1:
                raise ValueError("ambiguous match before first mismatch")
            current[matches[0] : matches[0] + len(old)] = new
    raise ValueError("no missing match")


def collect(root, registration, continuation, collection, reference, output):
    output.mkdir()
    audit = read(reference)
    campaign = read(collection)
    if (
        sha(registration) != campaign["registration"]
        or sha(continuation) != campaign["continuation"]
        or report(root, collection) != audit
    ):
        raise ValueError("directory rejection panel changed")
    groups = defaultdict(list)
    for row in audit["rows"]:
        if row["kind"] == "no_match":
            name, rep, _ = row["order"]
            groups[name, rep, row["turn"]].append(row["at"])
    inputs = []
    sources = {
        tuple(order): folder
        for name in sorted({k[0] for k in groups})
        for order, folder, _ in schedule(root, registration, continuation, name)
        if order[2] == "orch"
    }
    for (name, rep, turn), requests in groups.items():
        order = (name, rep, "orch")
        folder = sources[order]
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve() / "workspace"
            practice.prepare(practice.TASKS[name], base)
            if snapshot(base)[0] != read(folder / "initial.json"):
                raise ValueError("starting tree mismatch")
            actions = load(folder, "orch", turn)
            if name in ("D17", "D18"):
                batches = list(
                    long_cases(
                        base,
                        folder,
                        actions,
                        order,
                        read(folder / "result.json"),
                        select=conflict,
                    )
                )
            else:
                batches = list(
                    multi_cases(base, folder, actions, order, turn, select=conflict)
                )
            if [b["request"] for b in batches] != requests:
                raise ValueError("incomplete batch list")
            for batch in batches:
                (original,) = [
                    a for a in actions if a.start == batch["request"] and conflict(a)
                ]
                path, index, _, _ = first_mismatch(batch)
                match = FAILURE.fullmatch(original.result["message"])
                if batch["expected"] is not None or match.groups() != (
                    path,
                    str(index),
                ):
                    raise ValueError("original rejection differs from reference")
                inputs.append({**batch, "hunk": index})
    if not inputs or len(inputs) != audit["patches"]["no_match"]:
        raise ValueError("missing input")
    save(output / "inputs.json", inputs)
    save(
        output / "reference.json",
        {
            "scope": "First exact missing match in each rejected D batch. No change is expected in any file.",
            "source": sha(reference),
            "driver": sha(Path(__file__)),
            "reconstruction": sha(Path(__file__).with_name("late_patch_replay.py")),
            "inputs": sha(output / "inputs.json"),
            "batches": [{**report_row(b), "hunk": b["hunk"]} for b in inputs],
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser()
    for name in (
        "root",
        "registration",
        "continuation",
        "collection",
        "reference",
        "output",
    ):
        cli.add_argument(name, type=Path)
    collect(**vars(cli.parse_args()))
