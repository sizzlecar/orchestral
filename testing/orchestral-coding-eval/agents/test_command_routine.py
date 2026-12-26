import unittest

from command_routine import evidence
from test_command_defaults import launch


class RoutineChecks(unittest.TestCase):
    def setUp(self):
        self.calls = [
            launch("python3 -B format_check.py", "RIDGE_761", 7, 1),
            launch("python3 -B lint.py", "LAKE_084", 0, 1),
        ]
        self.lines = [
            "start-0 0",
            "end-0 400000000",
            "start-1 500000000",
            "end-1 1300000000",
        ]

    def test_require_both_distinct_exits_and_exact_commands(self):
        original = evidence("routine", self.calls, self.lines)
        self.assertTrue(original["markers"])
        self.assertTrue(original["commands"])
        self.assertTrue(original["observed_exits_and_order"])
        self.assertFalse(original["overlap"])
        for calls in (self.calls[:1], self.calls * 2, self.calls[::-1][:1] * 2):
            self.assertFalse(evidence("routine", calls, self.lines)["commands"])
        self.calls[0].result["exit_code"] = 0
        self.assertFalse(
            evidence("routine", self.calls, self.lines)["observed_exits_and_order"]
        )

    def test_detect_overlapping_and_incomplete_marker_spans(self):
        overlap = [
            "start-0 0",
            "start-1 100000000",
            "end-0 400000000",
            "end-1 900000000",
        ]
        self.assertTrue(evidence("routine", self.calls, overlap)["overlap"])
        for lines in (
            overlap[:3],
            overlap + overlap,
            overlap[:3] + ["end-1 899999999"],
            overlap[:3] + [overlap[2]],
            [""],
        ):
            self.assertFalse(evidence("routine", self.calls, lines)["markers"])


if __name__ == "__main__":
    unittest.main()
