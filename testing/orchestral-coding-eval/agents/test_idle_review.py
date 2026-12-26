"""Verify the published two-turn receipts without new model calls."""

import unittest

from exercise_receipts import read
from exercises import HERE, sha
from idle_review import REG
from idle_trial import BINARY, TASK


class IdleReview(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = read(HERE.parent / "reports/2026-12-26-idle.json")

    def test_frozen_plan_and_coverage(self):
        d = self.data
        self.assertEqual(d["registration"], REG)
        self.assertEqual(d["reviewers"]["idle_review.py"], sha(HERE / "idle_review.py"))
        self.assertEqual(d["design"]["task"], TASK)
        self.assertEqual(d["clients"], d["design"]["clients"])
        self.assertEqual(d["clients"]["orch"]["sha256"], BINARY)
        self.assertEqual(
            [[r["task"], r["repetition"], r["client"]] for r in d["attempts"]],
            d["design"]["order"],
        )
        self.assertEqual(len({s for r in d["attempts"] for s in r["session"]}), 6)
        self.assertTrue(d["metering_complete"])
        self.assertAlmostEqual(
            d["estimated_usd"], sum(r["usage"]["usd"] for r in d["attempts"])
        )
        self.assertLessEqual(d["estimated_usd"], d["design"]["cap"])

    def test_meter_totals(self):
        for row in self.data["attempts"]:
            observed = row["usage"]["observed"]
            batches = [b for t in row["turns"] for b in t["batches"]]
            self.assertEqual(len(batches), observed["requests"])
            for key in ("input", "cached", "output", "reasoning"):
                self.assertEqual(
                    sum(b[key + "_tokens"] for b in batches), observed[key]
                )
            for t in row["turns"]:
                ns = t["time_ns"]
                self.assertEqual(
                    ns["upstream"] + ns["outside"], t["elapsed_ms"] * 1_000_000
                )
                self.assertEqual(ns["between"] + ns["edges"], ns["outside"])
                self.assertEqual(
                    sum(b["upstream_ns"] for b in t["batches"]),
                    ns["upstream"] + ns["overlap_excess"],
                )
                self.assertEqual(
                    sum(b["gap_after_ns"] or 0 for b in t["batches"]), ns["between"]
                )

    def test_delivery_and_test_runs(self):
        for row in self.data["attempts"]:
            with self.subTest(client=row["client"]):
                self.assertTrue(row["delivered_within_limits"])
                self.assertEqual(len(row["turns"]), 2)
                self.assertEqual(len(row["replay"]["checks"]), 19)
                self.assertTrue(all(row["replay"]["checks"].values()))
                self.assertIn("README.md", row["replay"]["files"])
                suites = [
                    c
                    for b in row["turns"][1]["batches"]
                    for c in b["shell"]
                    if c["suite"]
                ]
                self.assertTrue(suites)
                self.assertEqual(suites[-1]["exit"], 0)
                self.assertGreater(sum(suites[-1]["unittest_counts"]), 0)
