import unittest

from action_trace import Action
from unobserved_exit import unresolved


def start(sid):
    return Action(
        "exec_command",
        {"cmd": "check"},
        1,
        1,
        {"alive": True, "session_id": sid},
        False,
    )


class UnobservedExit(unittest.TestCase):
    def test_identical_commands_keep_distinct_process_ids(self):
        poll = Action("write_stdin", {"session_id": 9}, 2, 2, {"exit_code": 7}, False)
        (unknown,) = unresolved([start(8), start(9), poll])
        self.assertEqual(unknown["launch_index"], 0)
        self.assertTrue(unknown["running_session"])
        self.assertFalse(unknown["later_same_text_exit_codes"])

    def test_later_success_does_not_retroactively_complete_first_launch(self):
        retry = Action("exec_command", {"cmd": "check"}, 3, 3, {"exit_code": 0}, False)
        (unknown,) = unresolved([start(9), retry])
        self.assertEqual(unknown["later_same_text_exit_codes"], [0])

    def test_no_exit_does_not_imply_running(self):
        (unknown,) = unresolved([Action("bash", {"command": "check"}, 1, 1, {}, True)])
        self.assertFalse(unknown["running_session"])
