"""Offline negative controls for the public repair pilot."""

import sys
import unittest

from action_trace import Execution
from interface_repairs import fixture
from interface_review import grade, verified


class InterfaceReview(unittest.TestCase):
    @unittest.skipUnless(sys.platform == "darwin", "sandbox-exec")
    def test_helper_only_test_does_not_prove_argument_forwarding(self):
        files = fixture("quote", True, True)
        files["test_app.py"] += """
    def test_price(self):
        from logic import price
        self.assertEqual(price(3),36)
"""
        row = grade("quote", files)
        self.assertTrue(row["suite"] and row["detect_logic"])
        self.assertFalse(row["detect_wiring"])

    @unittest.skipUnless(sys.platform == "darwin", "sandbox-exec")
    def test_observable_behavior_can_match_without_reference_helper(self):
        files = fixture("feed")
        files["app.py"] = files["app.py"].replace(
            "return titles(False)",
            "return (titles(True) if query.get('include_archived') == 'true' else []) + titles(False)",
        )
        files["test_app.py"] += """
    def test_request(self):
        self.assertEqual(app.get_books({'include_archived':'true'}), ['First','Second'])
"""
        row = grade("feed", files)
        self.assertTrue(row["public"] and row["detect_logic"] and row["detect_wiring"])
        self.assertFalse(row["helper"])

    def test_command_needs_final_tree_and_complete_matching_count(self):
        c = Execution(
            "python3 -B -m unittest -v",
            2,
            end=2,
            exit_code=0,
            stderr="Ran 2 tests in 0.01s\n\nOK\n",
        )
        self.assertEqual(verified([c], [0, 1, 1], 1, 2), 2)
        self.assertIsNone(verified([c], [0, 1, 2], 2, 2))
        self.assertIsNone(verified([c], [0, 1, 1], 1, 3))
        c.complete_output = False
        self.assertIsNone(verified([c], [0, 1, 1], 1, 2))
