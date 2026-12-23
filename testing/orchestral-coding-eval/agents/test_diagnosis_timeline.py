import unittest

from action_trace import Action
from diagnosis_timeline import failed, trace

RED = "running 1 test\ntest pkg::sample ... FAILED\ntest result: FAILED. 0 passed; 1 failed; 0 ignored\n"
GREEN = "running 1 test\ntest pkg::sample ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored\n"


def check(code, text, truncated=False):
    return Action(
        "exec_command",
        {"cmd": "cargo test -p pkg"},
        1,
        1,
        {"exit_code": code, "stdout": text, "truncated": truncated},
        False,
    )


def observe(*groups):
    calls = [
        {"reserved_usd": 0.1, "calls": [a.tool for a in group]} for group in groups
    ]
    return trace([a for group in groups for a in group], calls, "pkg::sample")


class DiagnosisTimeline(unittest.TestCase):
    def setUp(self):
        self.edit = Action("file_edit", {}, 1, 1, {}, False)
        self.red = check(101, RED)
        self.green = check(0, GREEN)

    def test_requires_exact_name_and_own_suite_counts(self):
        self.assertTrue(failed(RED, "pkg::sample"))
        self.assertFalse(failed(RED, "pkg::sam"))
        self.assertFalse(failed(RED.replace("1 failed", "2 failed"), "pkg::sample"))
        self.assertFalse(
            failed(
                RED.replace("test result:", "running 1 test\ntest result:"),
                "pkg::sample",
            )
        )

    def test_no_credit_for_truncation_or_same_batch_or_stale_check(self):
        facts = observe(
            [check(101, RED, True)],
            [self.red, self.edit],
            [self.green],
            [self.edit, self.green],
        )
        self.assertFalse(facts["failure_before_first_edit"])
        self.assertFalse(facts["pass_after_last_edit"])
        self.assertFalse(facts["failure_between_edits"])

    def test_test_first_and_intermediate_failures_are_distinct(self):
        facts = observe([self.edit], [self.red], [self.edit], [self.green])
        self.assertTrue(facts["failure_between_edits"])
        self.assertFalse(facts["failure_before_first_edit"])
        self.assertEqual(facts["passed_after_last_at"], [4])
        self.assertTrue(observe([self.red], [self.edit])["failure_before_first_edit"])

    def test_requires_complete_action_history(self):
        with self.assertRaises(ValueError):
            trace(
                [self.edit],
                [{"reserved_usd": 0.01, "calls": ["file_edit", "bash"]}],
                "pkg::sample",
            )
