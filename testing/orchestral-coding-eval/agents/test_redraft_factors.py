import importlib.util
import unittest
from collections import Counter

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("use the evaluation virtualenv")

import itertools
import tempfile
from pathlib import Path

from redraft_factors import CELLS, schedule, stable_silent_input, variant


class FactorTests(unittest.TestCase):
    def test_item_target_preserves_the_evidence_and_user_wording(self):
        note = "Answer aiming for at most 160 characters."
        native = {
            "input": [
                {"role": "system", "content": "A"},
                {"role": "user", "content": note},
                {"role": "system", "content": note},
            ],
            "tools": [{"name": "read"}],
            "tool_choice": "none",
        }
        changed = variant(native, "per-item")
        self.assertEqual(
            changed["input"][-1]["content"],
            "Answer aiming for at most 160 characters per requested item.",
        )
        changed["input"][-1]["content"] = note
        self.assertEqual(changed, native)
        self.assertEqual(len(schedule(True, per_item=True)), 8)

    def test_silent_input_only_normalizes_the_ephemeral_system_workspace(self):
        def scenario(suffix):
            root = (
                Path(tempfile.gettempdir()).resolve()
                / ("exercise-" + suffix)
                / "workspace"
            )
            return {
                "input": [
                    {"role": "system", "content": f"<cwd>{root}</cwd>\n{root}/README"},
                    {"role": "user", "content": "fixed"},
                ]
            }

        a, b = scenario("12345678"), scenario("abcdefgh")
        self.assertEqual(stable_silent_input(a), stable_silent_input(b))
        b["input"][1]["content"] = "changed"
        self.assertNotEqual(stable_silent_input(a), stable_silent_input(b))
        with self.assertRaises(ValueError):
            stable_silent_input(scenario("../bad"))

    def test_silent_probe_changes_only_the_final_length_target(self):
        order = schedule(True)
        self.assertEqual(len(set(map(tuple, order))), 8)
        self.assertEqual(
            Counter(c for _, c in order[::2]),
            {"trailing-disabled": 2, "no-character-target": 2},
        )
        note = "Answer aiming for at most 160 characters."
        native = {
            "input": [
                {"role": "system", "content": "A"},
                {"role": "user", "content": note},
                {"role": "system", "content": note},
            ],
            "tools": [{"name": "read"}],
            "tool_choice": "none",
        }
        changed = variant(native, "no-character-target")
        self.assertEqual(changed["input"][-1]["content"], "Answer.")
        changed["input"][-1]["content"] = note
        self.assertEqual(changed, native)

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
