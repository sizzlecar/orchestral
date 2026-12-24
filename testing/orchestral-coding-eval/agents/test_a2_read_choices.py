import unittest

from a2_read_choices import observe
from action_trace import Action


class PreEdit(unittest.TestCase):
    def test_first_read_and_edit_boundary(self):
        actions = [
            Action("file_read", {}, 1, 1),
            Action("file_edit", {}, 2, 2),
            Action("file_read", {"limit": 1}, 2, 2),
        ]
        calls = [
            {
                "reserved_usd": 1,
                "calls": names,
                "usage": {
                    "input_tokens": 10 + i,
                    "input_tokens_details": {"cached_tokens": 5},
                },
            }
            for i, names in enumerate([["file_read"], ["file_edit", "file_read"], []])
        ]
        counts, by = observe(calls, actions)
        self.assertEqual(counts["reads"], 1)
        self.assertEqual(counts["default_first_page"], 1)
        self.assertEqual(counts["explicit_limit"], 0)
        self.assertEqual(by, {"first": 5, "read": 6})
        self.assertEqual(counts["subsequent"], 6)
        with self.assertRaises(ValueError):
            observe(calls, actions[:-1])
