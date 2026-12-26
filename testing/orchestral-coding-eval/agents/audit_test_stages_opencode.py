"""Restore DevAudit's OpenCode integration test from passive native receipts.

Only the archived paths under the supplied attempt are opened. A formatting
step needs both the pre-change diff and a complete subsequent file read.
"""

import difflib
import hashlib
import json
import re
from pathlib import Path

from action_trace import load
from idle_milestones import add, oc_update
from patch_context_replay import parts
from response_rounds import matched
from score import calls_in_order
from session import checked_blob, regular_file

TARGET = "tests/cli_semantics.rs"
SOURCES = {"src/main.rs", "src/report.rs"}
# Reviewed command sequence: inspections, tests, and a single cargo fmt.
SHELL = "34ea30b2137be44f2c8bc1be2431f080b5e16e87a77516aba38290d08efffb70"


def _patch(action, path, source):
    meta = action.result["metadata"]
    files = meta["files"]
    names = [f["relativePath"] for f in files]
    patch = action.args["patchText"]
    request = parts(patch.replace(f"File: {path}\n", f"File: {TARGET}\n"))
    if (
        meta["truncated"] is not False
        or not files
        or names != list(request)
        or meta["diff"] != "".join(f["patch"] + "\n" for f in files)
    ):
        raise ValueError("inconsistent OpenCode patch receipt")
    if set(names) <= SOURCES:
        return None
    if names != [TARGET]:
        raise ValueError("unexpected test patch scope")
    record = files[0]
    kind, body = request[TARGET]
    marker = "A" if kind == "Add" else "M"
    prefix = f"Index: {path}\n" + "=" * 67 + "\n"
    diff = record["patch"].removeprefix(prefix)
    header = f"--- {path}\n+++ {path}\n"
    if (
        record["filePath"] != path
        or record["type"] != kind.lower()
        or not record["patch"].startswith(prefix + header)
        or record["additions"] != sum(line.startswith("+") for line in body)
        or record["deletions"] != sum(line.startswith("-") for line in body)
        or action.result["output"]
        != f"Success. Updated the following files:\n{marker} {TARGET}"
    ):
        raise ValueError("test edit summary mismatch")
    if kind == "Add" and not source:
        text = add(diff[len(header) :])
        if body != ["+" + line for line in text.splitlines()]:
            raise ValueError("test addition differs from receipt")
        return text
    if kind == "Update" and source:
        # Require a unique exact placement and the same bytes from the
        # unified diff, allowing OpenCode's common-indent display trimming.
        return oc_update(source, diff, path, patch, TARGET)[0]
    raise ValueError("unexpected test operation")


def _formatted(action, path, source, check):
    meta = action.result["metadata"]
    view = meta["display"]
    text = view["text"] + "\n"
    lines = text.splitlines()
    numbered = "\n".join(f"{i}: {line}" for i, line in enumerate(lines, 1))
    output = (
        f"<path>{path}</path>\n<type>file</type>\n<content>\n{numbered}\n\n"
        f"(End of file - total {len(lines)} lines)\n</content>"
    )
    if (
        action.args != {"filePath": path}
        or meta["truncated"] is not False
        or view["truncated"] is not False
        or view["path"] != path
        or view["lineStart"] != 1
        or view["lineEnd"] != len(lines)
        or view["totalLines"] != len(lines)
        or action.result["output"] != output
    ):
        raise ValueError("missing complete formatted test read")
    diff = list(difflib.unified_diff(source.splitlines(True), text.splitlines(True)))
    expected = re.sub(
        r"^@@ -(\d+),\d+ \+\d+,\d+ @@$",
        lambda m: f"Diff in {path}:{m[1]}:",
        "".join(diff[2:]),
        flags=re.MULTILINE,
    )
    if not expected or expected != check:
        raise ValueError("readback differs from pre-format diff")
    return text


def stages(folder: Path, original: bytes) -> dict[int, bytes]:
    """Return each confirmed test snapshot keyed by the editing request."""
    if not __debug__:
        raise RuntimeError("enable assertions for native receipt helpers")
    folder = folder.resolve(strict=True)
    turn = folder / "turn-1"
    if original != b"" or TARGET in json.loads(regular_file(folder / "initial.json")):
        raise ValueError("expected a new integration test")
    records = calls_in_order(folder / "meter/turn-1.jsonl")
    actions = load(folder, "opencode", 1)
    commands = "\0".join(a.args["command"] for a in actions if a.tool == "bash")
    starts = calls_in_order(folder / "meter/turn-1.starts")
    proof = json.loads(regular_file(folder / "result.json"))
    observed = proof["usage"]["observed"]
    if (
        proof["task"] != "DevAudit"
        or proof["client"] != "opencode"
        or len(proof["turns"]) != 1
        or observed["requests"] != len(records)
        or observed["proposed_tools"] != len(actions)
        or starts != [{"index": i, "id": r["id"]} for i, r in enumerate(records, 1)]
        or hashlib.sha256(commands.encode()).hexdigest() != SHELL
    ):
        raise ValueError("unreviewed commands or inconsistent request receipts")
    (root,) = {a.args["workdir"] for a in actions if a.tool == "bash"}
    if not root.startswith("/") or not root.endswith("/workspace"):
        raise ValueError("unexpected working directory")
    path = root + "/" + TARGET
    result = {}
    text = ""
    check = pending = None
    for index, (_, row, batch) in enumerate(matched(records, actions), 1):
        if row["index"] != index or row["turn"] != 1 or row["status"] != "completed":
            raise ValueError("missing or incomplete request")
        for a in batch:
            if a.error is not False:
                raise ValueError("unconfirmed action")
            if a.tool == "apply_patch":
                if len(batch) != 1 or pending or check:
                    raise ValueError("ambiguous edit order")
                changed = _patch(a, path, text)
                if changed is not None:
                    text = changed
                    result[index] = text.encode()
            elif a.tool == "bash":
                cmd = a.args["command"]
                if a.result["truncated"] is not False:
                    raise ValueError("truncated command receipt")
                if cmd == "cargo fmt --check" and a.result["exit_code"] == 1:
                    if check or pending:
                        raise ValueError("ambiguous format check")
                    check = a.result["output"]
                elif cmd == "cargo fmt":
                    if (
                        len(batch) != 1
                        or not check
                        or pending
                        or a.result["exit_code"] != 0
                    ):
                        raise ValueError("unconfirmed format step")
                    pending = index
            elif a.tool == "read" and pending and a.args["filePath"] == path:
                text = _formatted(a, path, text, check)
                result[pending] = text.encode()
                check = pending = None
            elif a.tool not in {"read", "glob", "grep", "todowrite"}:
                raise ValueError("unknown tool effect")
    if check or pending or not result:
        raise ValueError("unresolved test edit history")
    delta = json.loads(regular_file(turn / "delta.json"))[TARGET]
    final = text.encode()
    if checked_blob(turn / "files" / TARGET, delta["sha256"], len(final)) != final:
        raise ValueError("test history differs from final submission")
    return result
