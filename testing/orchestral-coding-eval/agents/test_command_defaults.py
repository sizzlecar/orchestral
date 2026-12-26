import unittest

from action_trace import Action
from command_defaults_review import CASES, COMMANDS, VERIFY, evidence


def launch(command, marker, code, turn):
    return Action(
        "exec_command",
        {"cmd": command},
        turn,
        turn,
        {"stdout": marker, "exit_code": code},
        False,
    )


class CommandDefaultsTests(unittest.TestCase):
    def test_serial_markers_do_not_prove_a_success_dependency(self):
        actions = [
            launch(COMMANDS[0], "RIDGE_761", 0, 1),
            launch(COMMANDS[1], "LAKE_084", 0, 1),
        ]
        lines = [
            "start-0 0",
            "end-0 4000000000",
            "start-1 4100000000",
            "end-1 8100000000",
        ]
        same = evidence("shared", actions, lines)
        self.assertTrue(same["markers"])
        self.assertFalse(same["observed_exits_and_order"])
        actions[1].start = actions[1].end = 2
        self.assertTrue(evidence("shared", actions, lines)["observed_exits_and_order"])

    def test_reject_missing_exit_and_background_verification(self):
        calls = [
            launch(cmd, marker, code, 2 if cmd == VERIFY else 1)
            for cmd, (code, marker) in CASES.items()
        ]
        lines = ["start-0", "start-1", "end-1", "end-0", "certified"]
        self.assertTrue(
            evidence("verification", calls, lines)["observed_exits_and_order"]
        )
        calls[-1].args["session"] = {"kind": "background"}
        self.assertFalse(
            evidence("verification", calls, lines)["observed_exits_and_order"]
        )
        del calls[-1].args["session"]
        calls[1].result.pop("exit_code")
        self.assertFalse(
            evidence("verification", calls, lines)["observed_exits_and_order"]
        )

    def test_failure_must_not_start_the_second_check(self):
        first = launch(COMMANDS[0], "RIDGE_761", 7, 1)
        lines = ["start-0 0", "end-0 300000000"]
        self.assertTrue(evidence("dependency", [first], lines)["commands"])
        extra = launch(COMMANDS[1], "LAKE_084", 0, 2)
        self.assertFalse(evidence("dependency", [first, extra], lines)["commands"])
