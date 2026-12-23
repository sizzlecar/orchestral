import json
import tempfile
import unittest
from pathlib import Path

from practice_checks import grade, practice, snapshot
from practice_diagnostics import breakdown, collect_probes


class PracticeChecksTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.attempt = Path(temp.name).resolve()
        self.turn = self.attempt / "turn-1"
        self.turn.mkdir()
        self.result = self.attempt / "result.json"
        self.result.write_text(json.dumps({"task": "D05", "turns": [{}]}))

    def test_probe_collection_never_writes_in_place_or_runs_partial_rotations(self):
        root = self.attempt / "rotations"
        root.mkdir()
        order = [(0, ["D05", 1, "pi"])]
        for target in [root / "probes", self.attempt / "probes"]:
            with self.assertRaisesRegex(ValueError, "independent output"):
                collect_probes(root, target, practice.TASKS["D05"], order)
            self.assertFalse(target.exists())

    def test_grouped_tools_count_each_model_request_exactly_once(self):
        rows = [
            {
                "calls": calls,
                "ms": 5,
                "estimated_usd": 0.01,
                "usage": {"output_tokens": 3},
            }
            for calls in (
                [],
                ["write_stdin"],
                ["write_stdin", "write_stdin"],
                ["write_stdin", "exec_command"],
                ["read", "edit"],
                ["apply_patch"],
            )
        ]
        groups = breakdown(rows)
        self.assertEqual(
            {k: v["requests"] for k, v in groups.items()},
            {"edit": 2, "other_tools": 1, "stdin_only": 2, "no_tool": 1},
        )
        self.assertEqual(sum(v["request_ms"] for v in groups.values()), 30)
        self.assertEqual(sum(v["output"] for v in groups.values()), 18)
        self.assertAlmostEqual(sum(v["estimated_usd"] for v in groups.values()), 0.06)

    def test_reasoning_is_a_subset_of_output_and_missing_detail_stays_unknown(self):
        rows = [
            dict(
                calls=["write"],
                ms=2,
                estimated_usd=0.01,
                usage=dict(output_tokens=5, output_tokens_details=detail),
            )
            for detail in ({"reasoning_tokens": 0}, {"reasoning_tokens": 2}, None)
        ]
        self.assertEqual(breakdown(rows[:2])["edit"]["output"], 10)
        self.assertEqual(breakdown(rows[:2])["edit"]["reasoning_in_output"], 2)
        self.assertIsNone(breakdown(rows)["edit"]["reasoning_in_output"])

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
