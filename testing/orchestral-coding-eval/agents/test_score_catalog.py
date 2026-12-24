"""The same task can have a different interaction contract in each catalog."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import score


class InteractionContract(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.catalog = self.root / "catalog.json"
        self.task = "example"
        self.report = {
            "mode": "agent",
            "agent": {"name": "orch", "model": "model"},
            "execution": {
                "tasks": [self.task],
                "repetitions": 1,
                "agent_timeout_secs_per_turn": 20,
                "client_order": ["orch"],
            },
            "suite_digest": "test",
            "base_commit": "revision",
            "planned_attempts": 1,
            "validations": [{"task": self.task, "valid": True}],
            "attempts": [
                {
                    "task": self.task,
                    "repetition": 1,
                    "verification": {"passed": True},
                    "status": "passed",
                    "violations": [],
                }
            ],
        }

    def evaluate(self, inspect, turns, writes=False):
        self.catalog.write_text(
            json.dumps({"tasks": [{"id": self.task, "inspect_first": inspect}]})
        )
        self.report["attempts"][0]["turns"] = [
            {"elapsed_ms": 20, "timed_out": False}
        ] * turns
        (self.root / "report.json").write_text(json.dumps(self.report))
        with (
            patch.object(
                score, "tally", return_value={"versions": ["model"], "issues": []}
            ),
            patch.object(score, "calls_in_order", return_value=[]),
            patch.object(score, "turn_delivered", return_value=True),
            patch.object(score, "events", return_value=["write"] if writes else []),
            patch.object(score, "summarize", return_value={}),
        ):
            return score.collect(self.root, catalog=self.catalog)["attempts"]["orch"][0]

    def test_catalog_controls_delivery_and_first_turn_writes(self):
        self.assertTrue(self.evaluate(True, 2)["automated"])
        self.assertFalse(self.evaluate(True, 1)["delivered"])
        violation = self.evaluate(True, 2, writes=True)
        self.assertTrue(violation["inspection_mutation"])
        self.assertFalse(violation["automated"])
        self.assertTrue(self.evaluate(False, 1, writes=True)["automated"])
        self.assertFalse(self.evaluate(False, 2)["automated"])

    def test_missing_task_is_not_silently_single_turn(self):
        self.task = "different"
        with self.assertRaisesRegex(ValueError, "catalog"):
            self.evaluate(False, 1)
