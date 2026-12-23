import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

from a_followthrough import command_counts
from action_trace import Action


def command(step, cmd, **result):
    return Action(
        "exec_command",
        {"cmd": cmd},
        step,
        step,
        {"stdout": "", "stderr": "", **result},
        False,
    )


class FollowthroughTests(unittest.TestCase):
    def test_success_text_in_a_live_process_is_not_a_successful_exit(self):
        actions = [
            command(
                1,
                "cargo test",
                alive=True,
                session_id=9,
                stdout="running 1 test\ntest check ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored\n",
            )
        ]
        before = command_counts(actions, {"check"}, set())
        self.assertEqual(before["target_before_unknown_exit"], 1)
        self.assertEqual(before["any_successful_named_target"], 0)
        actions.append(
            Action(
                "write_stdin",
                {"session_id": 9},
                3,
                3,
                {"exit_code": 1, "stdout": ""},
                False,
            )
        )
        after = command_counts(actions, {"check"}, set())
        self.assertEqual(after["unknown_exit"], 0)
        self.assertEqual(after["any_successful_named_target"], 0)

    def test_same_batch_and_edit_intervals_are_distinguished(self):
        actions = [
            command(1, "git diff --check", exit_code=0),
            command(1, "git diff --check", exit_code=0),
            Action("file_edit", {}, 2, 2, {}, False),
            command(3, "git status && git diff --check", exit_code=0),
            command(4, "git diff --check", exit_code=0),
        ]
        counts = command_counts(actions, set(), set())
        self.assertEqual(counts["repeated_diff"], 2)
        self.assertEqual(counts["intervening_edit_diff"], 1)

    def test_retry_requires_observed_package_failure_before_test_start(self):
        actions = [
            command(1, "cargo test -p one", alive=True, session_id=3),
            command(2, "cargo test", exit_code=0),
            Action(
                "write_stdin",
                {"session_id": 3},
                3,
                3,
                {"exit_code": 101, "stdout": ""},
                False,
            ),
            command(4, "cargo test -p one --lib", exit_code=0),
        ]
        counts = command_counts(actions, set(), {"one"})
        self.assertEqual(counts["whole_package_failed"], 1)
        self.assertEqual(counts["later_test_launch"], 1)
