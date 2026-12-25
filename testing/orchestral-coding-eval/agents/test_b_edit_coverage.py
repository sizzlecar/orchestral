import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from action_trace import Action, Execution
from b_edit_coverage import covers, markers, observed_lines, subset
from exercise_receipts import read
from exercises import sha


class RepairEvidenceTests(unittest.TestCase):
    def test_regions_require_multiple_distinct_original_lines_and_all_hunks(self):
        before = "\n".join(f"original value {i}" for i in range(12))
        after = before.replace("value 2", "edited").replace("value 9", "edited")
        regions = markers(before, after)
        self.assertEqual(len(regions), 2)
        self.assertTrue(covers(regions, set(before.splitlines())))
        self.assertFalse(covers(regions, regions[0]))
        self.assertFalse(covers([], set()))
        self.assertFalse(covers([{"original value 2"}], set(before.splitlines())))
        self.assertNotIn(
            "original value 1", markers(before + "\noriginal value 1", after)[0]
        )

    def test_read_observations_are_path_bound_and_before_edit_batch(self):
        def read_action(path, step, output):
            return Action(
                "read", {"filePath": path}, step, step, {"output": output}, False
            )

        observed = observed_lines(
            "src/a.py",
            [
                read_action("/workspace/src/a.py", 1, "    2: useful assignment"),
                read_action("prefixsrc/a.py", 1, "wrong file"),
                read_action("src/a.py", 2, "same batch"),
                Action(
                    "file_read", {"path": "src/a.py"}, 1, 1, {"content": "denied"}, True
                ),
            ],
            [
                Execution("cat src/a.py", 1, 1, 0, "prior command"),
                Execution("cat src/a.py", 1, 2, 0, "late completion"),
                Execution("cat src/a.py", 1, 1, 1, "command error"),
            ],
            2,
        )
        self.assertTrue({"useful assignment", "prior command"} <= observed)
        self.assertFalse(
            observed
            & {"wrong file", "same batch", "late completion", "command error", "denied"}
        )

    def test_subset_copies_only_selected_verified_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            turn = Path(tmp).resolve()
            files = turn / "files"
            files.mkdir()
            delta = {}
            for path in ("one.py", "two.py"):
                (files / path).write_text(path)
                delta[path] = {"sha256": sha(files / path), "mode": 420}

            def grade(folder, task, root):
                self.assertEqual(read(root / "delta.json"), {"one.py": delta["one.py"]})
                self.assertFalse((root / "files/two.py").exists())
                (root / "files/one.py").write_text("mutated")
                return {
                    "behavior": True,
                    "exit": 0,
                    "checked": 1,
                    "failed_or_missing": {},
                    "private": "omit",
                }

            with patch("b_edit_coverage.holdout_checks.grade", side_effect=grade):
                result = subset(None, None, turn, delta, ["one.py"])
                self.assertNotIn("private", result)
                self.assertEqual((files / "one.py").read_text(), "one.py")
                (files / "one.py").write_text("different")
                with self.assertRaises(ValueError):
                    subset(None, None, turn, delta, ["one.py"])
