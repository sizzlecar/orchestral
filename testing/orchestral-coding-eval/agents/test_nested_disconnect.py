import importlib.util
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

from nested_disconnect import account
from nested_prelaunch import run_remaining


class Unsettled(unittest.TestCase):
    def setUp(self):
        self.rows = [
            {
                "id": "paid",
                "reserved_usd": 0.5,
                "estimated_usd": 0.1,
                "provider_request_id": "p",
                "response_id": "r",
            },
            {
                "id": "a",
                "index": 4,
                "reserved_usd": 0.25,
                "rejected": "RemoteDisconnected",
                "delivered": False,
            },
            {
                "id": "b",
                "index": 14,
                "reserved_usd": 0.25,
                "rejected": "TimeoutError",
                "delivered": False,
            },
        ]
        self.events = [
            {"id": r["id"], "phase": "reserve", "usd": r["reserved_usd"]}
            for r in self.rows
        ]
        self.events.append({"id": "paid", "phase": "settle", "usd": 0.1})

    def test_account_retains_both_reservations(self):
        actual = account(self.events, self.rows, self.rows, 1)
        self.assertEqual(actual["requests_recorded"], 3)
        self.assertEqual(actual["settled_requests"], 1)
        self.assertEqual(actual["settled_estimated_usd"], 0.1)
        self.assertEqual(actual["reserved_unsettled_usd"], 0.5)
        self.assertIsNone(actual["total_estimated_usd"])

    def test_other_discrepancies_are_rejected(self):
        for rows, ledger, cap in (
            (self.rows, self.events, 0.95),
            (self.rows, self.events[:-1], 1),
            (self.rows, self.events + [{"id": "a", "phase": "settle", "usd": 0.1}], 1),
            (self.rows, [self.events[1], self.events[0], *self.events[2:]], 1),
            (self.rows + self.rows[:1], self.events, 1),
            *[
                ([*self.rows[:-1], self.rows[-1] | v], self.events, 1)
                for v in (
                    {"index": 15},
                    {"delivered": True},
                    {"usage": {}},
                    {"provider_request_id": "f"},
                    {"rejected": "request cap"},
                )
            ],
        ):
            with self.assertRaises(ValueError):
                account(ledger, rows, rows, cap)

    def test_never_reissue_when_destination_present(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("nested_prelaunch.attempt") as attempt,
        ):
            root = Path(tmp)
            plan = {
                "order": [["case", 1, "orch"]],
                "cases": {"case": {}},
                "started": 0,
                "wall_seconds": 1e12,
            }
            folder = root / "case-1-orch"
            for create in (folder.mkdir, lambda: folder.symlink_to("absent")):
                create()
                with self.assertRaisesRegex(ValueError, "already issued"):
                    run_remaining(root, None, None, plan, 0, set(), set())
                if folder.is_dir():
                    folder.rmdir()
            attempt.assert_not_called()
