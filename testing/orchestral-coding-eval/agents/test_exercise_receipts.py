import json
import tempfile
import unittest
from pathlib import Path

import exercises
from exercise_receipts import collect, delivered, probe_result, schedule
from exercises import limits, plan, practice, sha


class ReceiptTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.task = practice.TASKS["D05"]
        self.plan = {
            "tasks": sha(practice.HERE / "tasks.json"),
            "driver": sha(Path(exercises.__file__)),
            "holdout": None,
            "limits": {"D05": list(limits(self.task))},
            "order": [list(key) for key in plan([self.task], 1)],
        }

    def test_incomplete_receipts_do_not_estimate_a_total(self):
        (self.root / "plan.json").write_text(json.dumps(self.plan))
        result = collect(self.root)
        self.assertEqual(len(result["missing"]), 3)
        self.assertFalse(result["metering_complete"])
        self.assertIsNone(result["estimated_usd"])

    def test_dropping_a_peer_or_changing_limits_invalidates_plan(self):
        self.plan["order"].pop()
        with self.assertRaisesRegex(ValueError, "schedule"):
            schedule(self.plan, practice.TASKS)
        self.plan["limits"]["D05"][2] += 10
        with self.assertRaisesRegex(ValueError, "budgets"):
            schedule(self.plan, practice.TASKS)

    def test_probe_must_be_bound_to_current_delta(self):
        path = self.root / "turn-1" / "delta.json"
        path.parent.mkdir()
        path.write_text("{}")
        (self.root / "behavior.json").write_text(
            json.dumps(
                {
                    "probe": sha(practice.HERE / "check.py"),
                    "delta": sha(path),
                    "behavior": True,
                    "timeout": False,
                    "exit": 0,
                }
            )
        )
        self.assertTrue(probe_result(self.root, "D05"))
        path.write_text('{"file":null}')
        with self.assertRaisesRegex(ValueError, "stale"):
            probe_result(self.root, "D05")

    def test_exit_zero_needs_terminal_reply_and_correct_prompt(self):
        turn = self.root / "turn-1"
        turn.mkdir()
        prompt = turn / "prompt.txt"
        prompt.write_text(practice.prompt(self.task, 1))
        log = self.root / "meter" / "turn-1.jsonl"
        log.parent.mkdir()
        result = {
            "status": "pending_review",
            "turns": [
                {
                    "exit_code": 0,
                    "elapsed_ms": 600000,
                    "violations": [],
                    "timed_out": False,
                    "output_limit": False,
                }
            ],
        }
        log.write_text('{"delivered":false}\n')
        self.assertFalse(delivered(self.root, self.task, result))
        log.write_text('{"delivered":false}\n{"delivered":true}\n')
        self.assertTrue(delivered(self.root, self.task, result))
        result["turns"][0]["elapsed_ms"] += 1
        self.assertFalse(delivered(self.root, self.task, result))
        prompt.write_text("different instruction")
        with self.assertRaisesRegex(ValueError, "instruction"):
            delivered(self.root, self.task, result)
