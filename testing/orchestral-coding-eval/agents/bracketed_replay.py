"""Rebuild the first two DN2 candidate traces without executing recorded commands."""

import argparse
import os
import tempfile
from pathlib import Path

import nested_cases
from action_trace import EDITS, load
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from patch_context_replay import digest, hunks, parts, update
from response_rounds import matched
from score import calls_in_order


def after(text, body):
    # Existing context-only edits match one original ordered sequence.
    # Prior ordinary edits in these histories were all independently unique.
    ordered = any(a == b for a, b in hunks(body))
    return update(text, body, replay=ordered)


def capture(root, folder):
    rows = []
    issued = calls_in_order(folder / "meter/turn-1.jsonl")
    calls = list(matched(issued, load(folder, "orch", 1)))
    sources = {}
    checked = 0
    for step, (_, _, batch) in enumerate(calls, 1):
        for a in batch:
            if a.tool in EDITS and a.tool != "apply_patch":
                raise ValueError("unexpected separate edit")
            if a.tool == "file_read" and not a.error and a.args["path"] in sources:
                value = a.result
                if value.get("content") and not value.get("truncated_line_numbers"):
                    lines = sources[a.args["path"]].splitlines(keepends=True)
                    if value["content"] != "".join(
                        lines[value["start_line"] - 1 : value["end_line"]]
                    ):
                        raise ValueError("observed text differs from reconstruction")
                    checked += 1
            if a.tool != "apply_patch":
                continue
            changes = parts(a.args["patch"])
            if not changes or any(op != "Update" for op, _ in changes.values()):
                raise ValueError("expected only updates")
            for name in changes:
                path = root / name
                if path.resolve() != path or not path.is_file():
                    raise ValueError("unknown path")
                if name not in sources:
                    sources[name] = path.read_text()
            if a.error:
                if a.result.get("code") != "patch_conflict":
                    raise ValueError("not a conflict")
                expected = {
                    n: update(sources[n], body, replay=True)
                    for n, (_, body) in changes.items()
                }
                rows.append(
                    {
                        "attempt": folder.name,
                        "step": step,
                        "patch": a.args["patch"],
                        "input": {n: sources[n] for n in changes},
                        "expected": expected
                        if all(v is not None for v in expected.values())
                        else None,
                    }
                )
                continue
            sizes = {c["path"]: c["bytes"] for c in a.result["changes"]}
            if set(changes) != set(sizes):
                raise ValueError("different file set")
            for name, (_, body) in changes.items():
                text = after(sources[name], body)
                if text is None or len(text.encode()) != sizes[name]:
                    raise ValueError(f"size mismatch: {name} step {step}")
                sources[name] = text
    return rows, sources, checked


def collect(study, output):
    plan = read(study / "plan.json")
    task = nested_cases.cases()["DN2"]
    if plan["cases"]["DN2"] != task or plan["source"] != practice.SUITE["revision"]:
        raise ValueError("different case")
    runs = []
    batches = []
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve() / "workspace"
        practice.prepare(task, root)
        for rep in [1, 2]:
            folder = study / f"DN2-{rep}-orch"
            if snapshot(root)[0] != read(folder / "initial.json"):
                raise ValueError("different seed")
            cases, states, checked = capture(root, folder)
            delta = read(folder / "turn-1/delta.json")
            print(folder.name, [(c["step"], bool(c["expected"])) for c in cases])
            if any(
                digest(s) != delta.get(n, {}).get("sha256") for n, s in states.items()
            ):
                raise ValueError("mismatched final contents")
            batches.extend(cases)
            runs.append(
                {
                    "attempt": folder.name,
                    "checked_reads": checked,
                    "delta": sha(folder / "turn-1/delta.json"),
                    "result": sha(folder / "result.json"),
                    "meter": sha(folder / "meter/turn-1.jsonl"),
                }
            )
    if len(batches) != 8:
        raise ValueError("different conflict sample")
    output.mkdir()
    save(output / "new.json", batches)
    save(output / "old.json", [{**c, "expected": None} for c in batches])
    save(
        output / "report.json",
        {
            "scope": "DN2 first two Orch attempts. Reconstructed patch inputs and independent exact ordered placements, not a task grade or a savings estimate.",
            "plan": sha(study / "plan.json"),
            "driver": sha(Path(__file__)),
            "attempts": runs,
            "new": sha(output / "new.json"),
            "old": sha(output / "old.json"),
            "batches": [
                {
                    "attempt": c["attempt"],
                    "step": c["step"],
                    "patch": digest(c["patch"]),
                    "inputs": {n: digest(v) for n, v in c["input"].items()},
                    "expected": {n: digest(v) for n, v in c["expected"].items()}
                    if c["expected"]
                    else None,
                }
                for c in batches
            ],
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study", type=Path)
    parser.add_argument("output", type=Path)
    collect(**vars(parser.parse_args()))
