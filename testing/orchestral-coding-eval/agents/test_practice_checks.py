import json
import tempfile
import unittest
from pathlib import Path

from practice_checks import grade, practice, snapshot


class PracticeChecksTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.attempt = Path(temp.name).resolve()
        self.turn = self.attempt / "turn-1"
        self.turn.mkdir()
        self.result = self.attempt / "result.json"
        self.result.write_text(json.dumps({"task": "D05", "turns": [{}]}))

    def test_missing_or_extra_turns_do_not_receive_credit(self):
        for turns in [[], [{}, {}]]:
            self.result.write_text(json.dumps({"task": "D05", "turns": turns}))
            with self.assertRaisesRegex(ValueError, "one recorded turn"):
                grade(self.attempt)

    def test_wrong_baseline_aborts_before_running_candidate_code(self):
        (self.attempt / "initial.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "initial worktree mismatch"):
            grade(self.attempt)

    @unittest.skipUnless(Path("/usr/bin/sandbox-exec").exists(), "macOS sandbox")
    def test_unmodified_workspace_fails_behavioral_grading(self):
        root = self.attempt / "original"
        practice.prepare(practice.TASKS["D05"], root)
        files, _ = snapshot(root)
        (self.attempt / "initial.json").write_text(json.dumps(files))
        (self.turn / "delta.json").write_text("{}")
        result = grade(self.attempt)
        self.assertFalse(result["behavior"])
        self.assertFalse(result["timeout"])
        self.assertIn("exit", (self.attempt / "behavior.log").read_text())
