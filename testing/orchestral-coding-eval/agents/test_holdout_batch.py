import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from exercises import plan, sha
from holdout_batch import batch, replay


class HoldoutBatchTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.attempt = self.root / "B09-1-orch"
        self.turn = self.attempt / "turn-2"
        self.turn.mkdir(parents=True)
        self.delta = self.turn / "delta.json"
        self.delta.write_text("{}")
        self.result = self.attempt / "result.json"
        self.task = {"id": "B09", "turns": ["first", "second"]}
        self.result.write_text(
            json.dumps({"task": "B09", "client": "orch", "turns": [{}, {}]})
        )
        self.row = {
            "task": "B09",
            "client": "orch",
            "repetition": 1,
            "delivered_within_limits": False,
            "result_digest": sha(self.result),
        }

    def replay(self):
        return replay(self.root, self.root, self.task, self.row)

    @patch("holdout_checks.grade")
    def test_ignores_stale_sidecar_and_checks_last_turn_even_on_delivery_failure(
        self, grade
    ):
        (self.attempt / "behavior.json").write_text('{"behavior":false}')
        grade.return_value = {"behavior": True, "exit": 0}
        row = self.replay()
        grade.assert_called_once_with(self.root, self.task, self.turn)
        self.assertTrue(row["verification"]["behavior"])
        self.assertFalse(row["delivery"])
        self.assertEqual(row["delta_sha256"], sha(self.delta))
        self.assertEqual(row["turn"], 2)

    @patch("holdout_checks.grade")
    def test_changed_attempt_or_delta_stops_replay(self, grade):
        def mutate(*args):
            self.delta.write_text('{"other":null}')
            return {"behavior": True}

        grade.side_effect = mutate
        with self.assertRaisesRegex(ValueError, "changed during"):
            self.replay()
        self.result.write_text(self.result.read_text() + "\n")
        with self.assertRaisesRegex(ValueError, "differs from"):
            self.replay()
        grade.assert_called_once()

    @patch("holdout_checks.grade")
    def test_grader_errors_are_unresolved_and_do_not_expose_details(self, grade):
        for exc in (
            ValueError("private path"),
            subprocess.TimeoutExpired("private command", 5),
        ):
            grade.side_effect = exc
            row = self.replay()
            self.assertIsNone(row["verification"]["behavior"])
            self.assertNotIn("private", json.dumps(row))

    @patch("holdout_batch.replay")
    @patch("holdout_batch.collect")
    @patch("holdout_batch.holdout")
    def test_only_complete_panels_enter_behavior_replay(self, holdout, collect, run):
        tasks = {f"B{i:02d}": {"id": f"B{i:02d}"} for i in range(1, 17)}
        holdout.return_value = tasks
        rows = [
            {"task": t, "repetition": r, "client": c}
            for t, r, c in plan(tasks.values(), 5)
        ]
        collect.return_value = {
            "metering_complete": True,
            "registration": sha(self.result),
            "plan_digest": "test",
            "attempts": rows,
        }
        run.side_effect = [
            {
                "delivery": bool(i),
                "verification": {"behavior": (True, False, None)[i % 3]},
            }
            for i in range(240)
        ]
        report = batch(self.root, self.root, self.result)
        self.assertEqual(report["behavior_passed_delivery_failed"], 1)
        self.assertEqual(report["unresolved"], 80)
        self.assertEqual(report["behavior_passed"], 80)
        self.assertEqual(report["behavior_failed"], 80)
        rows[-1] = rows[0]
        with self.assertRaisesRegex(ValueError, "fully reconciled"):
            batch(self.root, self.root, self.result)
        self.assertEqual(run.call_count, 240)
