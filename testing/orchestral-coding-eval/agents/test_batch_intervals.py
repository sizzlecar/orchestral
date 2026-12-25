import unittest

from action_trace import Action
from batch_intervals import breakdown


def row(at, end, *cmds, phase="other"):
    return (
        phase,
        {"timing_ns": {"upstream": at, "eof": end}},
        [Action("exec_command", {"cmd": cmd}, 1) for cmd in cmds],
    )


class TestBreakdown(unittest.TestCase):
    def test_mixed_batch_counts_once_and_polls_are_separate(self):
        got = breakdown(
            [
                row(0, 1, "git status", "cargo test -p lib", "cargo test -p app"),
                row(12, 15, phase="poll_only"),
                row(20, 23, phase="with_edit"),
                row(31, 32, "cargo test -p lib narrow"),
                row(38, 43),
            ],
            1,
        )
        self.assertEqual(got["whole_package_batches"], 1)
        self.assertEqual(got["whole_package_ns"], 11)
        self.assertEqual(got["test_ns"], 17)
        self.assertEqual(got["before_test_ns"], 11)
        self.assertEqual(got["after_test_ns"], 6)
        self.assertEqual(got["poll_ns"], 5)
        self.assertEqual(got["edge_ns"], 1_000_000 - 43)
        self.assertEqual(got["between_ns"], 30)

    def test_no_successor_or_no_edit(self):
        result = breakdown([row(10, 100, "cargo test -p lib")], 1)
        self.assertEqual(result["test_batches"], 0)
        self.assertEqual(result["turns_with_edit"], 0)
        self.assertEqual(result["edge_ns"], 999910)

    def test_incomplete_and_overlapping_intervals_are_rejected(self):
        for rows in ([], [row(2, 1)], [row(1, 4), row(3, 6)], [row(0, 2_000_000)]):
            with self.assertRaises(ValueError):
                breakdown(rows, 1)
