"""Reconstruct DevAudit's first Pi submission from receipts, without running any commands."""

import hashlib
import json
import re
from difflib import unified_diff
from pathlib import Path

from action_trace import load
from meter import digest
from response_rounds import matched
from score import calls_in_order
from session import regular_file
from workspace_audit_fixture import TEST

TARGET = "tests/primary.rs"
# This archive has no per-command snapshots. Pin the manually reviewed sequence
# (inspection, tests, synthetic workspaces, formatter, checks, git diff). Only
# the successful formatter invocation below can change the test through bash.
SHELL = "3a8637f698439e146ae121438e314b5dc5421e9d6bddd231cafde349f1c99cfb"
CHECK = "cargo fmt --check && cargo test --locked"
FORMAT = "cargo fmt && cargo test --locked"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def edit(source, action):
    """Apply exact, nonoverlapping requests and match Pi's four-line-context patch."""
    replacements = []
    for pair in action.args["edits"]:
        old, new = pair["oldText"], pair["newText"]
        start = source.find(old)
        require(
            old and start >= 0 and source.find(old, start + 1) < 0,
            "missing or ambiguous edit",
        )
        replacements.append((start, start + len(old), new))
    updated = source
    boundary = len(source)
    for start, end, new in sorted(replacements, reverse=True):
        require(end <= boundary, "overlapping edits")
        updated = updated[:start] + new + updated[end:]
        boundary = start
    patch = "".join(
        unified_diff(
            source.splitlines(keepends=True),
            updated.splitlines(keepends=True),
            TARGET,
            TARGET,
            n=4,
        )
    )
    require(patch and patch == action.result["details"]["patch"], "Pi patch mismatch")
    return updated


def formatted(source, log):
    """Replay rustfmt's check diff by original line, including every context line."""
    lines = source.splitlines(keepends=True)
    output = []
    cursor = 0
    for line in log.splitlines(keepends=True):
        header = re.fullmatch(r"Diff in .*/tests/primary\.rs:([1-9]\d*):\n", line)
        if header:
            start = int(header[1]) - 1
            require(cursor <= start < len(lines), "invalid rustfmt location")
            output.extend(lines[cursor:start])
            cursor = start
            continue
        require(line[0] in " +-", "unexpected rustfmt output")
        if line[0] != "+":
            require(
                cursor < len(lines) and lines[cursor] == line[1:],
                "rustfmt context mismatch",
            )
            cursor += 1
        if line[0] != "-":
            output.append(line[1:])
    result = "".join(output + lines[cursor:])
    require(result != source and log.startswith("Diff in "), "missing rustfmt changes")
    return result


def stages(folder: Path, original: bytes) -> dict[int, bytes]:
    """Return the post-edit and post-format bytes, keyed by one-based model request."""
    folder = folder.resolve()
    turn = folder / "turn-1"
    raw = calls_in_order(folder / "meter/turn-1.jsonl")
    actions = load(folder, "pi", 1)
    commands = [a.args["command"] for a in actions if a.tool == "bash"]
    require(digest("\0".join(commands)) == SHELL, "unreviewed Pi commands")
    initial = json.loads(regular_file(folder / "initial.json"))[TARGET]["sha256"]
    delta = json.loads(regular_file(turn / "delta.json"))[TARGET]["sha256"]
    final = regular_file(turn / "files" / TARGET)
    require(hashlib.sha256(final).hexdigest() == delta, "delivery digest mismatch")

    result = {}
    source = pending = None
    for index, (_, row, batch) in enumerate(matched(raw, actions), 1):
        require(
            row["index"] == index and row["turn"] == 1 and row["status"] == "completed",
            "incomplete or unordered meter",
        )
        for a in batch:
            require(a.tool in {"read", "edit", "bash"}, "unreviewed Pi tool")
            if a.tool == "bash":
                cmd = a.args["command"]
                if cmd == CHECK and a.error is True:
                    require(
                        len(batch) == 1
                        and a.result["exit_code"] == 1
                        and not a.result["truncated"]
                        and result
                        and pending is None,
                        "invalid rustfmt check",
                    )
                    pending = (index, formatted(source, a.result["output"]))
                elif cmd == FORMAT:
                    require(
                        len(batch) == 1
                        and a.error is False
                        and a.result["exit_code"] == 0
                        and pending
                        and pending[0] == index - 1,
                        "unverified format invocation",
                    )
                    source = pending[1]
                    pending = None
                    result[index] = source.encode()
                continue
            if a.args["path"] != TARGET:
                require(
                    a.tool == "read"
                    or a.args["path"] in {"src/main.rs", "src/report.rs"},
                    "unexpected edit target",
                )
                continue
            require(a.error is False, "unsuccessful Pi test operation")
            if a.tool == "read":
                # generate() formats TEST before initializing the project. Accept
                # the raw fixture only when the initial read differs solely in layout.
                source = a.result["structuredContent"]
                (block,) = a.result["content"]
                require(
                    not result
                    and digest(source) == initial
                    and block["text"] == source,
                    "initial test snapshot mismatch",
                )
                if original != source.encode():
                    tokens = re.compile(r'"(?:[^"\\]|\\.)*"|\w+|\S')
                    require(
                        original == TEST.encode()
                        and tokens.findall(source) == tokens.findall(TEST),
                        "wrong fixture input",
                    )
            else:
                require(
                    source is not None and len(batch) == 1 and pending is None,
                    "unanchored or concurrent test edit",
                )
                source = edit(source, a)
                result[index] = source.encode()
    require(
        result and pending is None and source.encode() == final,
        "reconstructed bytes differ from delivery",
    )
    return result
