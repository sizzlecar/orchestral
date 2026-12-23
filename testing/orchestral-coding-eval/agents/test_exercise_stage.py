import json
import tempfile
import unittest
from pathlib import Path

from exercise_stage import Campaign, Stop, reconcile
from native import CLIENTS


class CampaignTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.settings = self.root / "settings.json"
        self.long = self.root / "long.json"
        self.opts = {
            "model": "gpt-6-luna",
            "cap": 0.1,
            "limits": [32, 4096],
            "identities": dict.fromkeys(CLIENTS, "fixed"),
            "tools": {},
        }
        self.settings.write_text(json.dumps(self.opts))
        self.long.write_text(json.dumps(dict(self.opts, limits=[96, 4096])))
        self.ledger = self.root / "ledger.jsonl"
        self.files = {32: self.settings, 96: self.long}
        self.log = self.root / "turn-1.jsonl"
        self.receipt = self.log.with_suffix(".cleanup")
        self.row = {
            "index": 1,
            "id": "id",
            "model": self.opts["model"],
            "reserved_usd": 0.04,
            "estimated_usd": 0.01,
            "provider_request_id": "req",
            "response_id": "resp",
        }
        self.entries = [
            {"id": "id", "phase": "reserve", "usd": 0.04},
            {"id": "id", "phase": "settle", "usd": 0.01},
        ]

    def emit(self):
        self.log.write_text(json.dumps(self.row) + "\n")
        self.receipt.write_text(
            json.dumps({"metering_complete": True, "campaign_exhausted": False})
        )
        self.ledger.write_text("".join(json.dumps(r) + "\n" for r in self.entries))

    def test_deadline_is_checked_for_the_entire_rotation_and_again_after_setup(self):
        stage = Campaign(self.files, 3786, start=0)
        stage.admit(600, 2, 3, now=0)
        with self.assertRaisesRegex(Stop, "time"):
            stage.admit(600, 2, 3, now=0.1)
        stage.admit(600, 1, 1, now=3155)
        with self.assertRaisesRegex(Stop, "time"):
            stage.admit(600, 1, 1, now=3156)

    def test_drift_or_separate_spending_limits_fail_closed(self):
        self.long.write_text(json.dumps(dict(self.opts, cap=0.2, limits=[96, 4096])))
        with self.assertRaises(ValueError):
            Campaign(self.files, 3600)
        folder = self.root / "other"
        folder.mkdir()
        second = folder / "long.json"
        second.write_text(json.dumps(dict(self.opts, limits=[96, 4096])))
        with self.assertRaises(ValueError):
            Campaign({32: self.settings, 96: second}, 3600)
        stage = Campaign({32: self.settings}, 3600)
        self.settings.write_text("{}")
        with self.assertRaises(Stop):
            stage.before(self.settings, 600, 1)

    def test_reconcile_on_every_turn_and_refuse_used_ledger(self):
        stage = Campaign(self.files, 3600)
        self.emit()
        stage.settle(self.root, 1)
        self.assertEqual(stage.spent, 0.01)
        with self.assertRaises(ValueError):
            Campaign(self.files, 3600)
        with self.assertRaises(Stop):
            stage.settle(self.root, 1)
        self.entries.pop()
        self.emit()
        with self.assertRaises(ValueError):
            reconcile(self.ledger, [self.row], 0.1)

    def test_insufficient_reservation_stops_before_preparing_a_client(self):
        stage = Campaign(self.files, 9000)
        stage.spent = 0.065
        with self.assertRaisesRegex(Stop, "budget"):
            stage.admit(1800, 1, 3)
        with self.assertRaisesRegex(Stop, "budget"):
            stage.before(self.settings, 600, 1)
        self.assertFalse(self.ledger.exists())

    def test_missing_receipt_or_extra_reservation_stops_before_next_turn(self):
        stage = Campaign(self.files, 3600)
        self.emit()
        self.receipt.unlink()
        with self.assertRaises(Stop):
            stage.settle(self.root, 1)
        self.entries.append({"phase": "reserve", "usd": 0.01, "id": "extra"})
        self.emit()
        with self.assertRaises(Stop):
            stage.settle(self.root, 1)
