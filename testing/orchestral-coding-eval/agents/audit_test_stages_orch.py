"""Reconstruct DevAudit's Orch integration test edits without running recorded commands."""

import hashlib
import json
from pathlib import Path

from action_trace import load
from patch_context_replay import advance, formatted, parts
from response_rounds import matched
from score import calls_in_order
from session import regular_file

TARGET = "tests/cli.rs"


def _edit(current, action):
    """Bind the proposed operations to the committed change summary."""
    if action.tool == "apply_patch":
        proposed = {
            path: op.lower() for path, (op, _) in parts(action.args["patch"]).items()
        }
    else:
        proposed = {action.args["path"]: "update"}
    changes = action.result["changes"]
    if (
        len(changes) != action.result["changed_files"]
        or len(changes) != len(proposed)
        or {c["path"]: c["operation"] for c in changes} != proposed
    ):
        raise ValueError("edit operations disagree with the change summary")
    if TARGET not in proposed:
        return current
    (change,) = [c for c in changes if c["path"] == TARGET]
    if change["operation"] != ("add" if current is None else "update"):
        raise ValueError("unexpected integration test mutation")
    updated = advance(current, TARGET, action)
    if (
        updated is None
        or updated == current
        or len(updated.encode()) != change["bytes"]
    ):
        raise ValueError("inconsistent test edit size")
    if not updated.endswith("\n") or (
        current is not None
        and change["final_newline"] != {"before": "lf", "after": "lf"}
    ):
        raise ValueError("unexpected newline change")
    return updated


def _format(current, action):
    # Match only the observed commands after creation. --check never writes.
    # formatted() runs an independent, fixed rustfmt in an isolated workspace.
    commands = action.args["cmd"].split(" && ")
    writes = commands[0] == "cargo fmt"
    if writes and action.result["exit_code"] != 0:
        raise ValueError("unconfirmed formatting")
    for command in commands[int(writes) :]:
        if command not in {
            "cargo test --locked",
            "cargo fmt -- --check",
            "git diff --check",
            "git diff --stat",
            "git diff -- src/main.rs src/report.rs tests/cli.rs",
            "git status --short",
            r"printf '\n--- status ---\n'",
        }:
            raise ValueError("unaccounted command after test creation")
    return formatted(current) if writes else current


def _check_read(current, result):
    if (
        result["path"] != TARGET
        or result["start_line"] != 1
        or not result["eof"]
        or result["truncated"]
        or result["truncated_line_numbers"]
        or result["content"] != current
    ):
        raise ValueError("reconstructed test differs from the observed file")


def stages(folder: Path, original: bytes) -> dict[int, bytes]:
    """Return complete test snapshots keyed by the request that changed their bytes."""
    folder = folder.resolve(strict=True)
    meter = folder / "meter"
    turn = folder / "turn-1"
    if original != b"" or TARGET in json.loads(regular_file(folder / "initial.json")):
        raise ValueError("expected a newly created test file")
    if not json.loads(regular_file(meter / "turn-1.session")).get("journal_sha256"):
        raise ValueError("missing archived journal digest")
    actions = load(folder, "orch", 1)  # Checks the journal and retained outputs.
    requests = calls_in_order(meter / "turn-1.jsonl")
    starts = calls_in_order(meter / "turn-1.starts")
    proof = json.loads(regular_file(folder / "result.json"))
    observed = proof["usage"]["observed"]
    if (
        proof["task"] != "DevAudit"
        or proof["client"] != "orch"
        or len(proof["turns"]) != 1
        or observed["requests"] != len(requests)
        or observed["proposed_tools"] != len(actions)
        or starts != [{"index": i, "id": r["id"]} for i, r in enumerate(requests, 1)]
        or any(
            r["index"] != i or r["turn"] != 1 or r["status"] != "completed"
            for i, r in enumerate(requests, 1)
        )
    ):
        raise ValueError("inconsistent DevAudit request receipts")

    snapshots = {}
    current = None
    pending_read = False
    for _, request, batch in matched(requests, actions):
        before = current
        for action in batch:
            if action.error is not False:
                raise ValueError("unresolved tool failure")
            if action.tool in {"apply_patch", "file_edit"}:
                if pending_read:
                    raise ValueError("formatted file was not read back")
                current = _edit(current, action)
            elif action.tool == "file_read":
                if action.args["path"] == TARGET:
                    _check_read(current, action.result)
                    pending_read = False
            elif action.tool == "exec_command":
                if current is not None:
                    current = _format(current, action)
                    pending_read |= action.args["cmd"].split(" && ")[0] == "cargo fmt"
            else:
                raise ValueError("unknown tool in DevAudit trace")
        if before != current:
            if len(batch) != 1:
                raise ValueError("ambiguous test edit batch")
            snapshots[request["index"]] = current.encode()

    delivered = regular_file(turn / "files" / TARGET)
    delta = json.loads(regular_file(turn / "delta.json"))[TARGET]
    if (
        pending_read
        or not snapshots
        or next(reversed(snapshots.values())) != delivered
        or hashlib.sha256(delivered).hexdigest() != delta["sha256"]
    ):
        raise ValueError("inconsistent final test snapshot")
    return snapshots
