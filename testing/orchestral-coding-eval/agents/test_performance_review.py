import json
import statistics
import unittest

from performance_review import measured, timings


def sample(size, old, values):
    return {
        "size": size,
        "baseline_candidate_ns": [[old, v] for v in values],
        "median_ratio": statistics.median(v / old for v in values),
    }


class PerformanceEvidence(unittest.TestCase):
    def test_large_sample_needs_both_ratio_and_eight_wins(self):
        self.assertTrue(measured(sample(10000, 100, [80] * 8 + [105]))["passed"])
        self.assertFalse(measured(sample(10000, 100, [70] * 7 + [100, 105]))["passed"])
        self.assertFalse(measured(sample(10000, 100, [81] * 9))["passed"])

    def test_small_regression_requires_absolute_and_relative_increase(self):
        self.assertTrue(measured(sample(40, 1000, [6000] * 9))["passed"])
        self.assertTrue(measured(sample(40, 50000, [60000] * 9))["passed"])
        self.assertFalse(measured(sample(40, 1000, [6001] * 9))["passed"])

    def test_summary_without_valid_pairs_never_establishes_a_pass(self):
        small = json.dumps(sample(40, 100, [100] * 9))
        big = json.dumps(sample(10000, 100, [10] * 9))
        marker = "D11 behavioral probe passed"
        self.assertEqual(len(timings("D11", [small, big, marker], True)), 2)
        self.assertEqual(timings("D11", ["output mismatch"], False), [])
        for bad in (
            [small, marker],
            [big, small, marker],
            [small, small, marker],
            [small, big],
        ):
            with self.assertRaises(ValueError):
                timings("D11", bad, True)
        with self.assertRaises(ValueError):
            timings("D11", [small, big], False)
        for vals in ([1] * 8, [0] * 9, [float("nan")] * 9, [True] * 9):
            with self.assertRaises(ValueError):
                measured(sample(40, 100, vals))
        row = sample(10000, 100, [95] * 9)
        row["median_ratio"] = 0.8
        with self.assertRaises(ValueError):
            measured(row)
