import json
import tempfile
import unittest
from pathlib import Path

import exercise_receipts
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

    def test_budget_stop_during_turn_is_missing_and_cannot_be_scored(self):
        self.plan["campaign"] = {"usd_cap": 0.01}
        (self.root / "plan.json").write_text(json.dumps(self.plan))
        (self.root / "stop.json").write_text(
            json.dumps({"completed": 0, "planned": 3, "reason": "budget exhausted"})
        )
        attempt = self.root / "D05-1-orch"
        meter = attempt / "meter"
        meter.mkdir(parents=True)
        (attempt / "result.json").write_text("{}")
        (meter / "manifest.json").write_text("{}")
        (meter / "turn-1.jsonl").write_text(
            json.dumps({"rejected": "campaign cap", "index": 1})
        )
        result = collect(self.root)
        self.assertEqual(result["recorded"], 0)
        self.assertEqual(len(result["missing"]), 3)
        self.assertEqual(result["stop"]["denied"], 1)
        self.assertIsNone(result["estimated_usd"])
        self.assertFalse(result["metering_complete"])
        (self.root / "D05-1-pi/meter").mkdir(parents=True)
        (self.root / "D05-1-pi/meter/turn-1.jsonl").write_text("{}")
        with self.assertRaises(ValueError):
            collect(self.root)

    def test_dropping_a_peer_or_changing_limits_invalidates_plan(self):
        self.plan["order"].pop()
        with self.assertRaisesRegex(ValueError, "schedule"):
            schedule(self.plan, practice.TASKS)
        self.plan["limits"]["D05"][2] += 10
        with self.assertRaisesRegex(ValueError, "budgets"):
            schedule(self.plan, practice.TASKS)

    def test_each_turn_must_reconcile_limits_and_workspace_separately(self):
        receipt = {
            "metering_complete": True,
            "campaign_exhausted": False,
            "workspace_mutated": False,
        }
        call = {
            "reserved_usd": 0.02,
            "usage": {"output_tokens": 4096},
            "requested_model": "m",
        }
        check = exercise_receipts.check_turn
        check(receipt, [call], [], (600, 1, 4096), "m")
        for changes in [
            {"metering_complete": False},
            {"workspace_mutated": True},
            {"campaign_exhausted": True},
        ]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                check({**receipt, **changes}, [call], [], (600, 1, 4096), "m")
        for calls in [
            [],
            [call, call],
            [{**call, "usage": {"output_tokens": 4097}}],
            [{**call, "requested_model": "other"}],
        ]:
            with self.subTest(calls=calls), self.assertRaises(ValueError):
                check(receipt, calls, [], (600, 1, 4096), "m")

    def test_multi_turn_time_is_cumulative_but_deadline_fraction_is_worst_turn(self):
        turns = [
            {"elapsed_ms": 200000, "timed_out": False},
            {"elapsed_ms": 450000, "timed_out": True},
        ]
        self.assertEqual(
            exercise_receipts.timing(turns, 600),
            {"ms": 650000, "fraction": 0.75, "timeout": True},
        )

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
            "client": "orch",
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
        log.write_text('{"index":1,"delivered":false}\n')
        self.assertFalse(delivered(self.root, self.task, result))
        log.write_text('{"index":1,"delivered":false}\n{"index":2,"delivered":true}\n')
        output = turn / "stdout.txt"
        output.write_text(" \n")
        self.assertFalse(delivered(self.root, self.task, result))
        output.write_text("answer")
        self.assertTrue(delivered(self.root, self.task, result))
        log.write_text('{"index":2,"delivered":false}\n{"index":1,"delivered":true}\n')
        self.assertFalse(delivered(self.root, self.task, result))
        log.write_text('{"index":1,"delivered":true}\n')
        result["turns"][0]["elapsed_ms"] += 1
        self.assertFalse(delivered(self.root, self.task, result))
        prompt.write_text("different instruction")
        with self.assertRaisesRegex(ValueError, "instruction"):
            delivered(self.root, self.task, result)
