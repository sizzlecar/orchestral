import unittest

from action_trace import Action
from process_evidence import cell, history


class HistoryTests(unittest.TestCase):
    def test_same_batch_does_not_influence_prior_window(self):
        actions = [
            Action("exec_command", {"cmd": "pwd"}, 1),
            Action("exec_command", {"cmd": "git status", "yield_time_ms": 1000}, 3),
            Action("exec_command", {"cmd": "cargo test", "yield_time_ms": 1000}, 3),
        ]
        self.assertEqual(history(actions), ("omitted", "test", 1000))
        self.assertEqual(history(actions[1:]), ("none", "test", 1000))
        actions[-1].start = 4
        self.assertEqual(history(actions), ("mixed", "test", 1000))

    def test_missing_and_duplicate_decisions_fail_closed(self):
        row = {"case": "key", "repetition": 1, "arm": "native", "choice": "key"}
        key = ["key", 1, "native"]
        self.assertTrue(cell({"trials": [row], "order": [key]})[tuple(key)])
        for rows, order in (([], [key]), ([row, row], [key, key])):
            with self.assertRaises(ValueError):
                cell({"trials": rows, "order": order})
