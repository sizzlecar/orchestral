"""Verify that recounting never fills gaps or credits the same request twice."""

import copy
import json
import unittest

import contract_ledger as ledger


class ReceiptVerification(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = ledger.REPORTS / (ledger.PREFIX + "ledger.jsonl")
        cls.entries = list(map(json.loads, path.read_text().splitlines()))

    def test_incomplete_or_extra_record(self):
        for entries in (self.entries[1:], self.entries + self.entries[:1]):
            with self.assertRaises(AssertionError):
                ledger.verify(entries)

    def test_reused_provider_id(self):
        entries = copy.deepcopy(self.entries)
        entries[-1]["ids"][1] = entries[0]["ids"][1]
        with self.assertRaises(AssertionError):
            ledger.verify(entries)

    def test_price_or_usage_mismatch(self):
        for key in ("usd", "output", "input", "cached", "cache_write"):
            entries = copy.deepcopy(self.entries)
            entries[0][key] += 1
            with self.assertRaises(AssertionError):
                ledger.verify(entries)

    def test_timings_match_when_recorded(self):
        first = next(ledger.attempts())
        case, arm, row = first
        times = [r["ms"] for r in self.entries if (r["case"], r["arm"]) == (case, arm)]
        entries = self.entries[: len(times)]
        self.assertGreater(len(entries), 1)
        row["ms_by_request"] = times
        self.assertEqual(ledger.meter.verify_attempts([first], entries)["attempts"], 1)
        times[0] += 1
        with self.assertRaises(AssertionError):
            ledger.meter.verify_attempts([first], entries)
