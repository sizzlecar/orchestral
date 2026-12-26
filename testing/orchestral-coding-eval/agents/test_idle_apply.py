"""Run packaged regressions with ORCH_IDLE_CLI=/path/to/orchestral."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from idle_apply import apply


def edit(path="meter_timing.py", old="before", new="after"):
    return {
        "name": "file_edit",
        "arguments": {"path": path, "old_text": old, "new_text": new},
    }


def proposal(body):
    return {
        "name": "apply_patch",
        "arguments": {"patch": f"*** Begin Patch\n{body}\n*** End Patch"},
    }


class IdleApplyTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "input"
        self.root.mkdir()
        self.original = self.root / "meter_timing.py"
        self.original.write_text("before\n")

    def replay(self, calls):
        here = Path(__file__).resolve()
        cli = Path(os.getenv("ORCH_IDLE_CLI", "unused"))
        config = Path(
            os.getenv("ORCH_IDLE_CFG", here.parents[3] / "configs/orchestral.cli.yaml")
        )
        report = apply(cli, config, self.root, calls)
        self.assertEqual(report, json.loads(json.dumps(report)))
        return report

    @patch("idle_apply._replay")
    def test_validate_whole_batch_before_dispatch(self, replay):
        for calls in [
            [],
            [None],
            [{"name": "exec_command", "arguments": {"cmd": "false"}}],
            [edit(), edit("../README.md")],
            [edit(str(self.original))],
            [edit("./score.py")],
            [edit("other.py")],
            [
                {
                    "name": "file_edit",
                    "arguments": dict(edit()["arguments"], workspace="/workspace"),
                }
            ],
            [
                proposal(
                    "*** Add File: README.md\n+ok\n*** Update File: ../other.py\n@@\n-x\n+y"
                )
            ],
            [proposal("*** Delete File: /outside")],
            [proposal("*** Add File: ..\\score.py\n+escape")],
            [proposal("*** Add File: README.md\n+one\n*** Add File: README.md\n+two")],
        ]:
            with self.subTest(calls=calls):
                self.assertFalse(self.replay(calls)["applied"])
        replay.assert_not_called()
        self.assertEqual(self.original.read_text(), "before\n")

    @patch("idle_apply._replay")
    def test_linked_source_rejected_before_dispatch(self, replay):
        alias = self.root / "score.py"
        alias.symlink_to(self.original)
        self.assertEqual(self.replay([edit("score.py")])["reason"], "unsafe_source")
        alias.unlink()
        os.link(self.original, alias)
        self.assertEqual(self.replay([edit()])["reason"], "unsafe_source")
        replay.assert_not_called()

    @unittest.skipUnless(os.environ.get("ORCH_IDLE_CLI"), "requires local packaged CLI")
    def test_real_cli_preserves_other_files_and_never_runs_new_code(self):
        marker = self.root / "executed"
        payload = f'open({str(marker)!r}, "w").close()'
        other = self.root / "unchanged.txt"
        other.write_text("keep")
        result = self.replay(
            [
                edit(new=payload),
                proposal(
                    "*** Add File: README.md\n+使用说明\n*** Add File: test_meter_timing.py\n+"
                    + payload
                ),
            ]
        )
        self.assertEqual(
            result,
            {
                "applied": True,
                "files": ["README.md", "meter_timing.py", "test_meter_timing.py"],
            },
        )
        self.assertEqual(self.original.read_text(), payload + "\n")
        self.assertEqual(
            (self.root / "test_meter_timing.py").read_text(), payload + "\n"
        )
        self.assertEqual((self.root / "README.md").read_text(), "使用说明\n")
        self.assertEqual(other.read_text(), "keep")
        self.assertFalse(marker.exists())
        self.assertEqual(
            sorted(p.name for p in self.root.iterdir()),
            result["files"] + ["unchanged.txt"],
        )

    @unittest.skipUnless(os.environ.get("ORCH_IDLE_CLI"), "requires local packaged CLI")
    def test_real_cli_records_conflicts_and_partial_effects_without_copy_back(self):
        result = self.replay(
            [proposal("*** Update File: meter_timing.py\n@@\n-wrong\n+after")]
        )
        self.assertFalse(result["applied"])
        self.assertEqual(result["codes"], ["patch_conflict"])
        partial = self.replay([edit(), edit(old="missing")])
        self.assertFalse(partial["applied"])
        self.assertEqual(partial["errors"], [1])
        self.assertEqual(partial["codes"], ["file_edit_no_match"])
        self.assertEqual(partial["files"], [])
        self.assertEqual(partial["staged_files"], ["meter_timing.py"])
        self.assertEqual(self.original.read_text(), "before\n")

    @unittest.skipUnless(os.environ.get("ORCH_IDLE_CLI"), "requires local packaged CLI")
    def test_real_cli_applies_an_array_and_an_update_hunk(self):
        self.original.write_text("first\nsecond\nthird\n")
        edits = [
            {"old_text": "first", "new_text": "one"},
            {"old_text": "third", "new_text": "three"},
        ]
        result = self.replay(
            [
                {
                    "name": "file_edit",
                    "arguments": {"path": "meter_timing.py", "edits": edits},
                }
            ]
        )
        self.assertTrue(result["applied"])
        self.assertEqual(self.original.read_text(), "one\nsecond\nthree\n")
        result = self.replay(
            [proposal("*** Update File: meter_timing.py\n@@\n-second\n+two")]
        )
        self.assertTrue(result["applied"])
        self.assertEqual(self.original.read_text(), "one\ntwo\nthree\n")
