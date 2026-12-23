import unittest
from dataclasses import replace

from action_trace import Action
from multi_verification_trace import inspect, shape, visible_tests

CMD = "cargo test -p orchestral-coding-eval"
OUTPUT = "running 1 test\ntest suite::case ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored\n"
EDIT = Action("file_edit", {}, 2, 3, {}, False)
TEST = Action(
    "exec_command", {"cmd": CMD}, 4, 4, {"stdout": OUTPUT, "exit_code": 0}, False
)
TARGETS = {"suite::case"}


class VerificationTests(unittest.TestCase):
    def test_command_must_start_after_the_edit_even_if_poll_is_later(self):
        cmd = replace(TEST, result={"session_id": 3, "stdout": "", "alive": True})
        poll = Action("write_stdin", {"session_id": 3}, 6, 6, TEST.result, False)
        self.assertTrue(inspect([EDIT, cmd, poll], TARGETS)["named_after_edit"])
        for finish in [4, 5, None]:
            self.assertFalse(
                inspect([replace(EDIT, end=finish), cmd, poll], TARGETS)[
                    "named_after_edit"
                ]
            )
        self.assertFalse(inspect([EDIT, cmd], TARGETS)["named_after_edit"])
        self.assertFalse(
            inspect(
                [EDIT, cmd, replace(poll, args={"session_id": 3, "chars": "yes"})],
                TARGETS,
            )["named_after_edit"]
        )

    def test_untrusted_incomplete_and_other_suites_are_not_confirmed(self):
        for change in [
            {"stdout": OUTPUT.replace("case", "other")},
            {"stdout": OUTPUT.replace("1 passed", "0 passed")},
            {"exit_code": 1},
            {"dropped_bytes": 1},
            {"truncated": True},
        ]:
            self.assertFalse(
                inspect(
                    [EDIT, replace(TEST, result={**TEST.result, **change})], TARGETS
                )["named_after_edit"]
            )
        for k in ["tty", "stdin_open"]:
            self.assertFalse(
                inspect([EDIT, replace(TEST, args={"cmd": CMD, k: True})], TARGETS)[
                    "named_after_edit"
                ]
            )
        self.assertFalse(
            inspect([EDIT, TEST], TARGETS | {"missing"})["named_after_edit"]
        )

    def test_compound_commands_allow_only_bounded_format_and_status_operations(self):
        self.assertEqual(shape(CMD), "direct")
        self.assertEqual(
            shape("cargo fmt --all && " + CMD + " && git diff --check"), "chain"
        )
        for cmd in [
            CMD + " | cat",
            CMD + " || true",
            CMD + " && cargo fmt --all",
            CMD + " && echo done",
            "echo test\n" + CMD,
            CMD + " --no-run",
        ]:
            self.assertEqual(shape(cmd), "other")

    def test_injected_test_name_alone_is_not_enough_to_exclude_it(self):
        data = {
            "driver": "a3da48ec13a8a945276ec97834806c1dbfa1753a0126b1097d2e982d08da7e86",
            "check": "mismatch",
        }
        with self.assertRaises(ValueError):
            visible_tests({"independent_report_contract", "other"}, data, "D20", 1)
