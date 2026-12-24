import unittest
from collections import Counter, defaultdict

from action_trace import Action
from foreground_charges import split
from meter import quote


def call(*names, count=1):
    usage = {
        "input_tokens": 16 * count,
        "input_tokens_details": {
            "cached_tokens": 4 * count,
            "cache_write_tokens": count,
        },
        "output_tokens": 8 * count,
        "output_tokens_details": {"reasoning_tokens": 3 * count},
    }
    return {
        "calls": list(names),
        "model": "gpt-6-luna",
        "reserved_usd": 1,
        "usage": usage,
        "estimated_usd": quote("gpt-6-luna", usage),
    }


class Charges(unittest.TestCase):
    def test_mixed_batch_gets_one_output_and_only_the_following_input(self):
        actions = [
            Action("bash", {"command": "cargo test"}, 0, 1),
            Action("read", {}, 0, 1),
            Action("file_edit", {}, 2, 3, error=True),
        ]
        rows = [call("bash", "read"), call("file_edit", count=2), call(count=3)]
        groups = defaultdict(Counter)
        for name, counts in split(rows, actions):
            groups[name].update(counts)
        self.assertEqual(
            set(groups), {"initial", "test", "tool_error", "without_tools"}
        )
        self.assertEqual(groups["initial"]["ordinary"], 11)
        self.assertEqual(groups["initial"]["output"], 0)
        self.assertEqual(groups["test"]["writes"], 2)
        self.assertEqual(groups["test"]["cache"], 8)
        self.assertEqual(groups["test"]["output"], 8)
        self.assertEqual(groups["tool_error"]["output"], 16)
        self.assertEqual(groups["tool_error"]["ordinary"], 33)
        self.assertEqual(groups["without_tools"]["input_requests"], 0)
        self.assertEqual(groups["without_tools"]["output_nanousd"], 12000)
        self.assertEqual(groups["without_tools"]["reasoning"], 9)

    def test_rejects_changed_charge_or_mismatched_calls(self):
        with self.assertRaises(ValueError):
            list(split([{**call(), "estimated_usd": 0}], []))
        with self.assertRaises(ValueError):
            list(split([call("read")], []))
