import importlib.util
import unittest
from collections import Counter

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("use the evaluation virtualenv")

import itertools

from redraft_factors import CELLS, schedule, variant


class FactorTests(unittest.TestCase):
    def test_order_balanced_by_position_and_adjacent_pair(self):
        order = schedule()
        self.assertEqual(len(order), 16)
        self.assertEqual(len({(k, c) for k, c in order}), 16)
        for i in range(4):
            self.assertCountEqual([c for _, c in order[i::4]], CELLS)
        pairs = Counter(
            (c, d) for (k, c), (l, d) in itertools.pairwise(order) if k == l
        )
        self.assertEqual(len(pairs), 12)
        self.assertEqual(set(pairs.values()), {1})

    def test_identical_observations_and_no_dispatch(self):
        turns = [
            {"role": "system", "content": "A"},
            {"role": "user", "content": "B"},
            {"type": "function_call_output", "output": "C"},
            {"role": "system", "content": "D"},
        ]
        native = {
            "tools": [{"name": "inspect"}],
            "tool_choice": "none",
            "input": turns,
            "stream": True,
        }
        for cell in CELLS:
            req = variant(native, cell)
            if cell.endswith("empty"):
                self.assertNotIn("tools", req)
                self.assertNotIn("tool_choice", req)
            else:
                self.assertEqual(req["tool_choice"], "none")
                self.assertEqual(req["tools"], native["tools"])
            if cell.startswith("leading"):
                self.assertEqual(
                    req["input"], [{"role": "system", "content": "A\nD"}, *turns[1:-1]]
                )
            else:
                self.assertEqual(req["input"], turns)
        self.assertEqual(native["input"][0]["content"], "A")
        with self.assertRaises(ValueError):
            variant({**native, "tool_choice": "auto"}, CELLS[1])
