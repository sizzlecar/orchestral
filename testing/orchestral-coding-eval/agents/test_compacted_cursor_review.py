"""Negative controls for the resumed-read audit."""

import json
import tempfile
import unittest
from pathlib import Path

from compacted_cursor_review import answer_shape, reconcile


class CursorReview(unittest.TestCase):
    def test_only_exact_lines_pass(self):
        lines = ["alpha", "beta"]
        for text, expected in [
            ("alpha\nbeta\n", "exact"),
            ("```text\nalpha\nbeta\n```", "fenced"),
            ("```text\nalpha\n", "missing_lines"),
            ("beta\nalpha", "other"),
            ("alpha\nbeta\nbeta", "other"),
            ("", "empty"),
        ]:
            with self.subTest(text=text):
                self.assertEqual(answer_shape(text, lines), expected)

    def test_disconnected_request_is_not_free_or_settled(self):
        with tempfile.TemporaryDirectory() as temp:
            meter = Path(temp)
            entry = {"id": "pending", "index": 1}
            (meter / "turn-2.starts").write_text(json.dumps(entry))
            (meter / "turn-2.jsonl").write_text(
                json.dumps(
                    dict(
                        entry,
                        requested_model="model",
                        reserved_usd=0.03,
                        rejected="RemoteDisconnected",
                    )
                )
            )
            ledger = meter / "live"
            ledger.write_text(
                json.dumps({"id": "pending", "phase": "reserve", "usd": 0.03})
            )
            seen = set()
            rows, charges = reconcile(meter, "model", seen)
            self.assertEqual(rows, [])
            self.assertEqual(charges["pending_usd"], 0.03)
            self.assertEqual(charges["usd"], 0)
            with self.assertRaises(ValueError):
                reconcile(meter, "model", seen)
            ledger.write_text(
                json.dumps({"id": "pending", "phase": "reserve", "usd": 0.02})
            )
            with self.assertRaises(ValueError):
                reconcile(meter, "model", set())
