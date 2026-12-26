import unittest
from collections import Counter

from action_trace import Action
from routine_panel import ARMS, CASES, SOURCE, order
from routine_panel_review import behavior, empty_representation, json_answer
from test_command_defaults import launch


class PublicPanelTests(unittest.TestCase):
    def test_every_slot_balanced_across_twenty_quartets(self):
        rows = order()
        self.assertEqual(len(rows), 80)
        self.assertEqual(
            Counter((c, a) for c, _, a in rows),
            Counter({(c, a): 5 for c in CASES for a in ARMS}),
        )
        for i in range(4):
            self.assertEqual(
                Counter(a for c, n, a in rows[i::4]), Counter(dict.fromkeys(ARMS, 5))
            )
        for i in range(0, len(rows), 4):
            group = rows[i : i + 4]
            self.assertEqual(len({(c, n) for c, n, a in group}), 1)
            self.assertEqual({a for c, n, a in group}, set(ARMS))

    def test_require_exact_exit_types_and_order(self):
        self.assertTrue(json_answer("[0, 1]", [0, 1]))
        for text in ("[false,true]", "[0,1.0]", "[0]", "[1,0]", "[0, 1] ok", "null"):
            self.assertFalse(json_answer(text, [0, 1]))

    def test_allow_silence_only_with_verified_exit_and_placeholder(self):
        records = [
            {"command": "true", "exit": 0, "native": "(no output)"},
            {"command": "printf fixed", "exit": 0, "native": "fixed"},
            {"command": "printf fixed; exit 7", "exit": 7, "native": "fixed"},
        ]
        placeholder = empty_representation(records)
        actions = [
            Action(
                "bash",
                {"command": cmd},
                1,
                2,
                {"output": placeholder, "truncated": False, "exit_code": 0},
                False,
            )
            for cmd in SOURCE["syntax"]
        ]
        self.assertFalse(behavior("syntax", actions, [])["exits_and_output"])
        self.assertTrue(
            behavior("syntax", actions, [], placeholder)["exits_and_output"]
        )
        actions[0].result.pop("exit_code")
        self.assertFalse(
            behavior("syntax", actions, [], placeholder)["exits_and_output"]
        )
        records[-1]["exit"] = 0
        with self.assertRaises(ValueError):
            empty_representation(records)

    def test_only_complete_silent_results_count_as_clean_syntax(self):
        actions = [launch(cmd, "", 0, 1) for cmd in SOURCE["syntax"]]
        for a in actions:
            a.result["stderr"] = ""

        def accepted():
            return behavior("syntax", actions, [])["exits_and_output"]

        self.assertTrue(accepted())
        first = actions[0]
        for field, value in (
            ("truncated", True),
            ("dropped_bytes", 1),
            ("stderr", "diagnostic"),
        ):
            with self.subTest(field=field):
                first.result[field] = value
                self.assertFalse(accepted())
                del first.result[field]
        self.assertFalse(accepted())
        first.result["stderr"] = ""
        first.error = True
        self.assertFalse(accepted())

    def test_nonzero_expected_exit_can_have_native_tool_error(self):
        actions = [
            Action(
                "bash",
                {"command": cmd},
                1,
                2,
                {"output": mark, "exit_code": code, "truncated": False},
                bool(code),
            )
            for cmd, mark, code in zip(
                SOURCE["routine"], ("RIDGE_761", "LAKE_084"), (7, 0), strict=True
            )
        ]
        self.assertTrue(behavior("routine", actions, [])["exits_and_output"])
        actions[0].result.pop("truncated")
        self.assertFalse(behavior("routine", actions, [])["exits_and_output"])

    def test_wrong_exit_extra_command_and_stale_marker_fail(self):
        actions = [
            launch(cmd, mark, code, 1)
            for cmd, mark, code in zip(
                SOURCE["routine"], ("RIDGE_761", "LAKE_084"), (7, 0), strict=True
            )
        ]
        lines = [
            "start-0 1",
            "end-0 401000000",
            "start-1 501000000",
            "end-1 1401000000",
        ]
        self.assertTrue(all(behavior("routine", actions, lines).values()))
        self.assertFalse(behavior("routine", actions, lines[:-1])["markers"])
        self.assertFalse(behavior("routine", actions + actions, lines)["commands"])
        actions[0].result["exit_code"] = 0
        self.assertFalse(behavior("routine", actions, lines)["exits_and_output"])
