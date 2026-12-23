import unittest

from a_after_edit import after, classify
from action_trace import Action


def row(*names):
    return {
        "calls": list(names),
        "reserved_usd": 1,
        "usage": {"input_tokens": 20, "input_tokens_details": {"cached_tokens": 6}},
    }


class AfterTests(unittest.TestCase):
    def test_launch_can_precede_edit_but_wait_must_follow(self):
        actions = [
            Action(
                "exec_command",
                {"cmd": "cargo test -p library"},
                1,
                2,
                {"alive": True, "session_id": 3},
            ),
            Action("file_edit", {}, 3, 4),
            Action("write_stdin", {"session_id": 3}, 5, 6, {"exit_code": 0}),
        ]
        rows = [row(a.tool) for a in actions] + [row()]
        self.assertEqual(after(rows, actions), {"edit": 14, "wait:check": 14})
        self.assertEqual(after(rows[:1], actions[:1]), {})

    def test_no_guessing_a_wait_origin_or_reusing_closed_handles(self):
        poll = Action("write_stdin", {"session_id": 3}, 1, 2, {"exit_code": 0})
        live = {3: "shell"}
        self.assertEqual(classify([poll], live), "wait:shell")
        with self.assertRaises(ValueError):
            classify([poll], live)

    def test_multiple_tools_share_one_successor(self):
        edit = Action("edit", {}, 1, 2)
        test = Action("bash", {"command": "cargo test && echo done"}, 3, 4)
        inspect = Action("read", {}, 3, 5)
        result = after([row("edit"), row("read", "bash"), row()], [edit, inspect, test])
        self.assertEqual(result, {"edit": 14, "check+inspect": 14})
