"""Check historical receipt links and synthetic boundary cases without private data."""

import unittest
from pathlib import Path

import b_deadlines as d


class DeadlineTests(unittest.TestCase):
    def test_longest_turn_is_inclusive_and_not_sum(self):
        rows = [
            (True, (150000, 150000), False),
            (True, (150001, 1), False),
            (True, (1, 300000), False),
            (True, (1, 300001), False),
            (True, (600000, 310000), False),
            (False, (10,), False),
            (False, (600001,), True),
        ]
        result = d.deadlines(rows)
        self.assertEqual(result["passed_by_fraction"], {"0.25": 1, "0.5": 3, "1": 5})
        self.assertEqual(result["valid"], 7)
        self.assertEqual(result["timeout"], 1)
        self.assertEqual(result["all_attempts"]["p95_ms"], 910000)
        feature = {("a", i, "orch"): row for i, row in enumerate(rows)}
        self.assertEqual(
            d.late_turns(feature, "orch"),
            {"first_only": 1, "followup_only": 2, "both": 1},
        )

    def test_followup_requires_common_success_on_same_repetition(self):
        rows = {
            ("a", 1, "orch"): (True, (10, 200000), False),
            ("a", 1, "pi"): (True, (20, 100000), False),
            ("a", 2, "orch"): (False, (1,), False),
            ("a", 2, "pi"): (True, (1, 1), False),
            ("a", 3, "orch"): (True, (1, 1), False),
            ("a", 3, "pi"): (False, (1,), False),
        }
        actual = d.feature_turns(rows, "pi")
        self.assertEqual(actual["common"], 1)
        self.assertEqual(actual["orch"]["total"]["p50_ms"], 200010)
        self.assertEqual(actual["pi"]["followup"]["p50_ms"], 100000)
        self.assertEqual(actual["orch"]["followup"]["over_quarter"], 1)
        del rows["a", 1, "orch"]
        self.assertIsNone(d.feature_turns(rows, "pi")["orch"]["first"]["p50_ms"])

    def test_report_matches_frozen_receipts_and_withheld_counts(self):
        data = d.read(d.REPORTS / "2026-12-26-b-deadlines.json")
        self.assertEqual(data["driver"], d.sha(Path(d.__file__)))
        old = d.checked(d.PAIRED, data["paired"])
        self.assertEqual(data["terminal"], old["sources"]["terminal"])
        terminal = d.checked(d.TERMINAL, data["terminal"])
        self.assertEqual(data["spark"], d.spark_summary(terminal))
        with self.assertRaises(ValueError):
            d.checked(d.TERMINAL, data["paired"])
        primary = d.checked(
            d.REPORTS / "2026-12-23-b-progress.json", old["sources"]["progress"]
        )
        for arm in d.CLIENTS:
            self.assertEqual(data["spark"][arm]["pending"], 1)
            self.assertEqual(data["spark"][arm]["valid"], 39)
            self.assertIsNone(data["spark"][arm]["all_attempts"])
            for kind in ("repair", "feature"):
                panel = data["local"][kind][arm]
                counts = panel["passed_by_fraction"]
                self.assertEqual(counts["1"], primary[kind][arm]["successful"])
                self.assertLessEqual(counts["0.25"], counts["0.5"])
                self.assertLessEqual(counts["0.5"], counts["1"])
                if kind == "feature":
                    self.assertEqual(
                        sum(panel["passed_over_quarter"].values()),
                        counts["1"] - counts["0.25"],
                    )
        for peer, result in old["comparisons"].items():
            turns = data["feature_common_success_ms"][peer]
            self.assertEqual(
                turns["common"],
                result["strata"]["feature"]["paired_rotations"]["both_passed"],
            )
            for arm in ("orch", peer):
                combined = data["local"]["combined"][arm]
                self.assertEqual(
                    combined["passed_by_fraction"]["0.5"],
                    result["local"]["values"][arm]["by_half"],
                )
                for phase in ("first", "followup", "total"):
                    self.assertEqual(turns[arm][phase]["observed"], turns["common"])
