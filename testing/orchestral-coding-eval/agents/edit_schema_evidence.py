"""Verify file_edit validation decisions on frozen public A/D calls without execution."""

import argparse
import os
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

import search_lines
from exercises import save, sha

ROOT = search_lines.ROOT
REPLAY = "replay_edit_argument_validation"
OLD_ERROR = "$ does not satisfy oneOf (0 matching branches)"


def collect(opts):
    cases = []
    totals = {k: Counter() for k in ("A", "D")}
    for group, _, actions in search_lines.pages(opts):
        counts = totals[group]
        counts["turns"] += 1
        for action in actions:
            if action.tool != "file_edit":
                continue
            code = action.result.get("code")
            if not action.error and code is None:
                counts["completed"] += 1
            elif action.error and code in ("file_edit_ambiguous", "file_edit_no_match"):
                counts["accepted_but_unmatched"] += 1
            elif (
                action.error
                and code == "input_schema_violation"
                and action.result.get("message") == OLD_ERROR
                and "old_text" in action.args
                and "new_text" not in action.args
                and "edits" not in action.args
            ):
                counts["rejected_missing_new_text"] += 1
            else:
                raise ValueError("unclassified historical edit result")
            cases.append((action.args, code == "input_schema_violation"))
    return totals, cases


def replay(cases):
    with tempfile.TemporaryDirectory(prefix="edit-schema-") as tmp:
        path = Path(tmp) / "input.json"
        path.write_bytes(search_lines.wire(cases))
        proc = subprocess.run(
            [
                "cargo",
                "test",
                "--offline",
                "--locked",
                "-j1",
                "-p",
                "orchestral-runtime",
                "--test",
                "file_edit_tool",
                REPLAY,
                "--",
                "--exact",
                "--ignored",
            ],
            env={**os.environ, "ORCH_EVAL_EDIT_INPUT": str(path)},
            cwd=ROOT,
            check=True,
            capture_output=True,
            text=True,
            timeout=480,
        )
        if f"test {REPLAY} ... ok" not in proc.stdout.splitlines():
            raise ValueError("missing replay")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in [
        "root",
        "original",
        "output",
        "receipt",
        "index",
        "panel",
        "mix",
        "waits",
        "public",
        "collection",
        "dest",
    ]:
        parser.add_argument(name, type=Path)
    opts = parser.parse_args()
    if opts.dest.exists():
        parser.error("expected new destination")
    totals, cases = collect(opts)
    replay(cases)
    save(
        opts.dest,
        {
            "scope": "Public A/D Orch file_edit proposals. Schema validation only. All historical decisions preserved and missing-field diagnostics checked exactly. No filesystem edits or inference about downstream outcomes.",
            "script": sha(Path(__file__)),
            "sessions": sha(Path(search_lines.__file__)),
            "panel": sha(opts.panel),
            "collection": sha(opts.collection),
            "validator": sha(ROOT / "core/orchestral-core/src/tool_protocol.rs"),
            "descriptor": sha(
                ROOT
                / "core/orchestral-runtime/src/tools/builtin/guarded_patch/file_edit.rs"
            ),
            "replay": sha(ROOT / "core/orchestral-runtime/tests/file_edit_tool.rs"),
            "verified": len(cases),
            "totals": totals,
        },
    )


if __name__ == "__main__":
    main()
