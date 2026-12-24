import unittest
from types import SimpleNamespace

from foreground_intervals import intervals


def batch(start, end, *commands, label="other"):
    calls = [
        SimpleNamespace(tool="exec_command", args={"cmd": cmd}) for cmd in commands
    ]
    return (
        label,
        {"timing_ns": {"received": start, "finished": end}, "estimated_usd": 0.125},
        calls,
    )


class ForegroundIntervalsTest(unittest.TestCase):
    def test_charge_whole_gap_once_to_previous_batch(self):
        rows = [
            batch(0, 1, "cargo test -p one", "cargo test -p two"),
            batch(5, 9, label="poll_only"),
            batch(18, 19, "git status"),
            batch(22, 25),
        ]
        result = intervals(rows)
        self.assertEqual(result["meter_ns"], 9)
        self.assertEqual(result["test_ns"], 4)
        self.assertEqual(result["test_requests"], 1)
        self.assertEqual(result["poll_ns"], 9)
        self.assertEqual(result["other_ns"], 3)
        self.assertEqual(result["usd"], 0.5)

    def test_pi_bash_and_single_reply(self):
        row = batch(0, 5)
        row[2].append(SimpleNamespace(tool="bash", args={"command": "cargo test"}))
        self.assertEqual(intervals([row, batch(12, 15)])["test_ns"], 7)
        self.assertEqual(intervals([row])["test_ns"], 0)

    def test_reject_invalid_or_overlapping_windows(self):
        for rows in ([batch(2, 1)], [batch(1, 5), batch(4, 8)]):
            with self.assertRaises(ValueError):
                intervals(rows)

    def test_union_diagnostic_preserves_charges_and_reports_all_overlap(self):
        rows = [
            batch(1, 10),
            batch(3, 5),
            batch(6, 13, "cargo test -p one"),
            batch(15, 19),
        ]
        result = intervals(rows, union=True)
        self.assertEqual(result["meter_ns"], 16)
        self.assertEqual(result["overlap_ns"], 6)
        self.assertEqual(result["overlapping_requests"], 2)
        self.assertEqual(result["test_ns"], 2)
        self.assertEqual(result["other_ns"], 0)
        self.assertEqual(result["requests"], 4)
        self.assertEqual(result["usd"], 0.5)
        for invalid in ([batch(2, 1)], [batch(3, 5), batch(2, 4)]):
            with self.assertRaises(ValueError):
                intervals(invalid, union=True)
