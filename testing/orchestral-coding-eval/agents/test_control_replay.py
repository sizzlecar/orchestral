import unittest

from control_replay import CHANGE, consistent, response


class ControlReplayTests(unittest.TestCase):
    def test_only_user_content_changes_the_action(self):
        for role in ("assistant", "system", "tool"):
            calls, visible = response("pi", 1, [{"role": role, "content": CHANGE}])
            self.assertFalse(visible)
            self.assertIn("original", calls[0][1])
        calls, visible = response(
            "pi",
            1,
            [{"role": "user", "content": [{"type": "input_text", "text": CHANGE}]}],
        )
        self.assertTrue(visible)
        self.assertIn("revised", calls[0][1])

    def test_abort_needs_a_started_tool_and_no_later_decision_or_action(self):
        first = {"after_control": False, "steer_visible": False}
        row = {
            "peer": "opencode",
            "case": "cancel",
            "terminal": "cancelled",
            "requests": [first],
            "starts": 1,
            "completed": False,
            "actions": [],
        }
        self.assertTrue(consistent(row))
        for changes in (
            {"starts": 0},
            {"starts": 2},
            {"completed": True},
            {"terminal": "end_turn"},
            {"requests": [first, first]},
            {"actions": ["original"]},
        ):
            self.assertFalse(consistent(row | changes))

    def test_steer_must_be_visible_immediately_and_change_the_action(self):
        first = {"after_control": False, "steer_visible": False}
        later = {"after_control": True, "steer_visible": True}
        row = {
            "peer": "pi",
            "case": "steer",
            "terminal": "agent_end",
            "requests": [first, later, later],
            "starts": 1,
            "completed": True,
            "actions": ["revised"],
        }
        self.assertTrue(consistent(row))
        self.assertFalse(consistent(row | {"requests": [first, first, later]}))
        self.assertFalse(consistent(row | {"actions": ["original"]}))
        self.assertFalse(consistent(row | {"actions": ["original", "revised"]}))
        self.assertFalse(consistent(row | {"peer": "orch"}))
