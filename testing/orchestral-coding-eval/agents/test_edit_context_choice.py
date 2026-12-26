"""Check public, projected edit choices. Optional real CLI runs have no shell or model."""

import json
import os
import subprocess
import tempfile
import unittest
from collections import Counter
from pathlib import Path

import edit_context_choice as choice
from action_trace import Action
from exercise_receipts import read
from exercises import HERE, sha
from idle_apply import _replay
from meter import digest, quote
from patch_context_replay import advance, parts

REPORT = choice.REPORTS / "2026-12-26-edit-context-choice.json"
TARGET = "plugins/orchestral-project-instructions-fs/src/lib.rs"


def reference(path):
    return subprocess.check_output(
        ["git", "show", f"{choice.BASE}:{path}"], cwd=HERE
    ).decode()


def before(source):
    return source.replace("remaining -= content.len()", "remaining -= bytes.len()")


def proposals(report):
    for row in report["trials"]:
        calls = row["actions"]
        for call in calls:
            tool, args = call["name"], call["args"]
            if tool in ("exec_command", "file_read", "file_search"):
                continue
            if len(calls) != 1 or row["case"] == "valid":
                raise ValueError("unexpected mixed edit batch")
            if tool == "apply_patch":
                if set(args) != {"patch"} or list(parts(args["patch"])) != [TARGET]:
                    raise ValueError("unexpected patch path")
            elif tool == "file_edit":
                if (
                    set(args) != {"path", "old_text", "new_text"}
                    or args["path"] != TARGET
                ):
                    raise ValueError("unexpected edit")
            else:
                raise ValueError(tool)
            yield row, Action(tool, args, 0)


class ContextChoice(unittest.TestCase):
    def setUp(self):
        self.report = read(REPORT)
        self.plan = self.report["plan"]

    def test_window_uses_updated_text_and_omits_large_updates(self):
        self.assertEqual(
            choice.window("old\nx\n", "new\nx\n"),
            {"start_line": 1, "changed_lines": [1, 1], "content": "new\nx"},
        )
        for new in ("", "a\n" * 10, "读" * 300, "old"):
            self.assertIsNone(choice.window("old", new))

    def test_receipts(self):
        rows = self.report["trials"]
        self.assertEqual([[r["case"], r["rep"], r["arm"]] for r in rows], choice.ORDER)
        self.assertEqual(len({r["receipt"] for r in rows}), len(rows))
        for name, key in self.plan["drivers"].items():
            self.assertEqual(sha(HERE / name), key)
        for r in rows:
            self.assertEqual(r["status"], "completed")
            self.assertAlmostEqual(r["usd"], quote(choice.MODEL, r["usage"]), places=10)
        self.assertAlmostEqual(
            sum(r["usd"] for r in rows), self.report["estimated_usd"], places=10
        )
        self.assertLessEqual(self.report["estimated_usd"], choice.CAP)

    def test_actual_proposed_changes_match_reference(self):
        sources = self.plan["sources"]
        original = reference(TARGET)
        for case, src in sources.items():
            self.assertEqual(len(set(src["overhead"])), 1)
            self.assertEqual(
                src["patched"][TARGET],
                digest(original if case == "valid" else before(original)),
            )
        counts = Counter()
        for r, action in proposals(self.report):
            self.assertEqual(advance(before(original), TARGET, action), original)
            counts[r["case"], r["arm"]] += 1
        self.assertEqual(
            [
                counts[c, a]
                for c in ("compiled", "corrected")
                for a in ("base", "window")
            ],
            [1, 0, 3, 2],
        )

    @unittest.skipUnless(
        os.getenv("EDIT_CONTEXT_CLI"), "set EDIT_CONTEXT_CLI to the package executable"
    )
    def test_packaged_edit_replay(self):
        cli = Path(os.environ["EDIT_CONTEXT_CLI"]).resolve(strict=True)
        config = cli.parent / "configs/orchestral.cli.yaml"
        self.assertEqual(sha(cli), self.plan["cli"])
        sources = self.plan["sources"]
        reference_files = {k: reference(k) for k in sources["valid"]["patched"]}
        self.assertEqual(
            {k: digest(v) for k, v in reference_files.items()},
            sources["valid"]["patched"],
        )
        seen = 0
        for row, action in proposals(self.report):
            with tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp).resolve()
                work = base / "workspace"
                for k, v in reference_files.items():
                    path = work / k
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes((before(v) if k == TARGET else v).encode())
                    self.assertEqual(sha(path), sources[row["case"]]["patched"][k])
                (observed,) = _replay(
                    cli, config, base, work, [(action.tool, json.dumps(action.args))]
                )
                self.assertIs(observed.error, False)
                self.assertEqual(observed.tool, action.tool)
                self.assertEqual(observed.args, action.args)
                self.assertEqual(
                    {
                        str(p.relative_to(work)): sha(p)
                        for p in work.rglob("*")
                        if p.is_file()
                    },
                    sources["valid"]["patched"],
                )
                seen += 1
        self.assertEqual(seen, 6)
