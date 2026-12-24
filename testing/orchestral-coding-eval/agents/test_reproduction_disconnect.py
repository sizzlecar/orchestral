"""An unconfirmed transport reservation stays open, even in behavior-only runs."""

import importlib.util
import unittest
from unittest.mock import patch

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

from diagnosis_review import review
from reproduction_disconnect import exposure


class ReproductionIncident(unittest.TestCase):
    def setUp(self):
        self.paid = {
            "id": "paid",
            "provider_request_id": "known",
            "reserved_usd": 0.5,
            "estimated_usd": 0.1,
        }
        self.lost = {
            "id": "lost",
            "reserved_usd": 0.25,
            "rejected": "RemoteDisconnected",
            "delivered": False,
        }
        self.rows = [self.lost, self.paid]
        self.events = [
            {"phase": "reserve", "id": "lost", "usd": 0.25},
            {"phase": "reserve", "id": "paid", "usd": 0.5},
            {"phase": "settle", "id": "paid", "usd": 0.1},
        ]

    def test_keep_open_reservation_and_refuse_total(self):
        self.assertEqual(
            exposure(self.events, self.rows, 0.75),
            {
                "requests_recorded": 2,
                "settled_requests": 1,
                "settled_estimated_usd": 0.1,
                "reserved_unsettled_usd": 0.25,
                "total_estimated_usd": None,
            },
        )

    def test_never_ignore_response_evidence_or_local_rejections(self):
        for change in (
            {"delivered": True},
            {"rejected": "request cap"},
            {"usage": {}},
            {"provider_request_id": ""},
            {"response_id": "reply"},
            {"http_status": 500},
            {"estimated_usd": 0},
            {"reserved_usd": 0.125},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                exposure(self.events, [self.lost | change, self.paid], 1)

    def test_enforce_order_unique_requests_exposure_and_settlements(self):
        for events, rows, cap in (
            (self.events, self.rows, 0.74),
            (self.events[:-1], self.rows, 1),
            (self.events, self.rows[::-1], 1),
            (self.events, [*self.rows, self.lost], 1),
            (self.events[1:], [self.paid], 1),
            (self.events + [{"phase": "settle", "id": "lost", "usd": 0}], self.rows, 1),
        ):
            with self.assertRaises(ValueError):
                exposure(events, rows, cap)

    def test_review_rechecks_supplement_and_does_not_bypass_strict_default(self):
        plan = {"panel": "reproduction"}
        with (
            patch("diagnosis_review.design", return_value=plan),
            patch("diagnosis_review.read", return_value=plan),
            patch("diagnosis_review.collect", side_effect=ValueError("strict")),
            patch(
                "reproduction_disconnect.reconcile", return_value=({}, set())
            ) as verify,
        ):
            with self.assertRaisesRegex(ValueError, "strict"):
                review("run", "ledger", "contract", "out")
            verify.assert_not_called()
            with self.assertRaisesRegex(ValueError, "changed incident"):
                review("run", "ledger", "contract", "out", nested_supplement="receipt")
            verify.assert_called_once_with("run", "ledger")
