"""Recover public rejected patch inputs, using only dedicated edit histories.

Reconstructed states are diagnostics. Compare observed file contents, change
sizes and the final snapshot. Never run commands or programs from the traces.
"""

import argparse
import hashlib
import os
import re
import tempfile
from collections import Counter
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercise_stage import match_registration
from exercises import practice, save, sha, snapshot
from rust_checks import Sandbox


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def parts(patch):
    lines = patch.replace("\r\n", "\n").removesuffix("\n").split("\n")
    if lines[0] != "*** Begin Patch" or lines[-1] != "*** End Patch":
        raise ValueError("unrecognized batch")
    files = {}
    for line in lines[1:-1]:
        header = re.fullmatch(r"\*\*\* (Update|Add|Delete) File: (.+)", line)
        if header:
            op, name = header.groups()
            if name in files or Path(name).is_absolute() or ".." in Path(name).parts:
                raise ValueError("duplicate or invalid path")
            body = []
            files[name] = op, body
        else:
            if not files:
                raise ValueError("expected file header")
            body.append(line)
    return files


def hunks(body):
    edits = []
    for line in body:
        if line.startswith("@@"):
            a, b = [], []
            edits.append((a, b))
        elif not edits:
            raise ValueError("missing hunk header")
        elif not line or line.startswith(" "):
            a.append(line[1:])
            b.append(line[1:])
        elif line.startswith("-"):
            a.append(line[1:])
        elif line.startswith("+"):
            b.append(line[1:])
        else:
            raise ValueError("unexpected patch line")
    return edits


def positions(lines, old, start):
    return (
        i
        for i in range(start, len(lines) - len(old) + 1)
        if lines[i : i + len(old)] == old
    )


def ordered(lines, edits):
    # Independent reference by enumerating up to two complete placements.
    def generate(k, pos):
        if k == len(edits):
            yield lines[pos:]
            return
        old, new = edits[k]
        for i in positions(lines, old, pos):
            for suffix in generate(k + 1, i + len(old)):
                yield lines[pos:i] + new + suffix

    if not any(a != b for a, b in edits) or any(not a for a, _ in edits):
        return None
    candidates = generate(0, 0)
    first = next(candidates, None)
    return first if next(candidates, None) is None else None


def update(text, body, *, replay):
    edits = hunks(body)
    lines = text.removesuffix("\n").split("\n") if text else []
    if replay:
        lines = ordered(lines, edits)
        if lines is None:
            return None
    else:
        for old, new in edits:
            (offset,) = positions(lines, old, 0)
            lines[offset : offset + len(old)] = new
    result = "\n".join(lines) + ("\n" if lines and text.endswith("\n") else "")
    return result if result != text else None


def advance(text, name, action):
    if action.tool == "apply_patch":
        op, body = parts(action.args["patch"])[name]
        if op == "Add" and text is None and all(line.startswith("+") for line in body):
            return "".join(line[1:] + "\n" for line in body)
        if op == "Update":
            return update(text, body, replay=False)
    if action.tool == "file_edit":
        for edit in action.args.get("edits", [action.args]):
            old, new = edit["old_text"], edit["new_text"]
            if text.count(old) != 1:
                raise ValueError("unknown file edit behavior")
            text = text.replace(old, new, 1)
        return text
    raise ValueError("unsupported mutation")


def rejected(action):
    return (
        action.tool == "apply_patch"
        and action.error
        and action.result.get("code") == "patch_invalid"
        and "hunk with no change" in action.result.get("message", "")
    )


def formatted(text):
    with tempfile.TemporaryDirectory(prefix="format-check-") as tmp:
        workspace = Path(tmp).resolve() / "workspace"
        workspace.mkdir()
        target = workspace / "subject.rs"
        target.write_text(text)
        code, _, _ = Sandbox(workspace).run(
            "rustfmt", "--edition", "2021", "--config", "skip_children=true", target
        )
        if code:
            raise ValueError("failed to reconstruct formatting")
        return target.read_text()


def reconstruct(root, folder, actions, name):
    path = root / name
    if path.resolve() != path:
        raise ValueError("indirect source")
    current = path.read_text() if path.exists() else None
    cases = []
    observations = 0
    for action in actions:
        if rejected(action):
            changed = parts(action.args["patch"])
            if name in changed:
                op, body = changed[name]
                if len(changed) != 1 or op != "Update":
                    raise ValueError("expected one file update")
                expected = update(current, body, replay=True)
                cases.append(
                    {
                        "attempt": folder.name,
                        "request": action.start,
                        "patch": "*** Begin Patch\n*** Update File: subject\n"
                        + "\n".join(body)
                        + "\n*** End Patch",
                        "original": digest(action.args["patch"]),
                        "input": current,
                        "expected": expected,
                    }
                )
        if action.error:
            continue
        if (
            action.tool == "exec_command"
            and name.endswith(".rs")
            and current is not None
        ):
            # Only run the fixed formatter above. Never execute the captured shell.
            cmd = action.args.get("cmd", "").partition("&&")[0].strip()
            if cmd in {"cargo fmt --all", f"rustfmt --edition 2021 {name}"}:
                current = formatted(current)
        if action.tool == "file_read" and action.args["path"] == name:
            # revision is an identity over path and stat metadata. Compare
            # the actual visible lines, including their newline delimiters.
            result = action.result
            if "content" in result and not result.get("truncated_line_numbers"):
                content = current.splitlines(keepends=True)
                if (
                    "".join(content[result["start_line"] - 1 : result["end_line"]])
                    != result["content"]
                ):
                    raise ValueError(
                        f"unaccounted read in {folder.name} at {action.start}"
                    )
                observations += 1
        if action.tool in {"apply_patch", "file_edit", "file_write"}:
            for change in action.result["changes"]:
                if change["path"] == name:
                    current = advance(current, name, action)
                    if current is None or len(current.encode()) != change["bytes"]:
                        raise ValueError(f"inconsistent mutation in {folder.name}")
    final = read(folder / "turn-1/delta.json").get(name)
    if digest(current) != (final["sha256"] if final else sha(path)):
        raise ValueError(f"unaccounted edits in {folder.name}")
    return cases, observations


def collect(campaign, registration, output):
    meta = read(campaign / "plan.json")
    reg = match_registration(meta, registration)
    if meta["tasks"] != sha(practice.HERE / "tasks.json"):
        raise ValueError("different task source")
    counts = Counter()
    batches = []
    for n in range(5, 11):
        name = f"D{n:02}"
        task = practice.TASKS[name]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve() / "workspace"
            practice.prepare(task, root)
            initial = snapshot(root)[0]
            for rep in range(1, 6):
                folder = campaign / f"{name}-{rep}-orch"
                if (
                    read(folder / "initial.json") != initial
                    or read(folder / "window.json")["order"] != [name, rep, "orch"]
                    or len(read(folder / "result.json")["turns"]) != 1
                ):
                    raise ValueError("different starting workspace or turn")
                actions = load(folder, "orch", 1)
                paths = set()
                for action in actions:
                    if action.tool == "apply_patch":
                        counts["calls"] += 1
                        counts["errors"] += bool(action.error)
                    if rejected(action):
                        counts["rejected_context"] += 1
                        paths.update(parts(action.args["patch"]))
                for path in sorted(paths):
                    items, observations = reconstruct(root, folder, actions, path)
                    batches.extend(items)
                    counts["checked_file_reads"] += observations
    if not batches or len(batches) != counts["rejected_context"]:
        raise ValueError("incomplete rejection replay")
    output.mkdir()
    save(output / "inputs.json", batches)
    report = {
        "scope": "D05-D10, all five public Orch attempts per task. Reconstructed edits, checked against visible reads, change lengths and final files. No live task verdict.",
        "driver": sha(Path(__file__)),
        "registration": reg,
        "counts": counts,
        "inputs": sha(output / "inputs.json"),
        "batches": [
            {
                "attempt": row["attempt"],
                "request": row["request"],
                "patch": row["original"],
                "input": digest(row["input"]),
                "expected": digest(row["expected"])
                if row["expected"] is not None
                else None,
            }
            for row in batches
        ],
    }
    save(output / "reference.json", report)
    print(counts, sum(b["expected"] is not None for b in batches))


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("campaign", "registration", "output"):
        parser.add_argument(arg, type=Path)
    collect(**vars(parser.parse_args()))
