import unittest
from dataclasses import replace

from action_trace import Action, Execution
from b_verification import classify_count, positive_count, pytest_invocation, summarize


def command(step, text, code=0):
    return Action(
        "bash",
        {"command": "pytest -q"},
        step,
        step,
        {
            "output": text,
            "exit_code": code,
            "truncated": False,
        },
        False,
    )


class VerificationTests(unittest.TestCase):
    def test_require_an_actual_test_invocation(self):
        for cmd in (
            "pytest -q",
            "./env/bin/pytest tests",
            "PYTHONPATH=lib python3.13 -m pytest",
        ):
            self.assertTrue(pytest_invocation(cmd))
        for cmd in (
            "",
            "pytest --co",
            "pytest --collect-only",
            "echo pytest",
            "python -m unittest",
            "python -c 'print(1)'",
            "python -m pytest; true",
            "pytest | cat",
            "pytest && pytest",
            "pytest $(printf tests)",
            "pytest 'oops",
        ):
            self.assertFalse(pytest_invocation(cmd))

    def test_exit_summary_and_complete_output_are_all_required(self):
        run = Execution(
            "pytest", 2, 3, 0, stdout="...\n=== 3 passed, 1 skipped in 1.20s ===\n"
        )
        self.assertEqual(positive_count(run), 3)
        for x in [
            replace(run, interactive=True),
            replace(run, tool_error=True),
            replace(run, end=None),
            replace(run, exit_code=1),
            replace(run, complete_output=False),
            replace(run, stdout=run.stdout * 2),
        ]:
            self.assertIsNone(positive_count(x))
        for text in (
            "3 passed",
            "0 passed in 0s",
            "1 failed, 3 passed in 12s",
            "3 passed in 0.01s\nwarning",
            "3 passed in 1s\n2 failed in 1s",
        ):
            self.assertIsNone(positive_count(replace(run, stdout=text)))

    def test_use_last_applied_edit_and_separate_request_boundaries(self):
        first = Action("edit", {}, 1, 1, {}, False)
        current = replace(first, start=3, end=3)
        rejected = replace(first, start=6, end=6, error=True)
        actions = [
            first,
            command(2, "9 passed in 2s"),
            current,
            command(3, "4 passed in 1s"),
            command(4, "5 passed in 2s"),
            rejected,
        ]
        evidence = summarize(actions, "9 passed, 4 passed, 5 passed and 5 passed")
        self.assertEqual(evidence["literal_counts"], 3)
        self.assertEqual(evidence["literal_strict_after"], 1)
        self.assertEqual(evidence["literal_only_before"], 1)
        self.assertEqual(evidence["literal_same_batch_or_overlapping"], 1)
        self.assertEqual(evidence["some_counts_seen_after"], 1)

    def test_late_poll_of_old_command_does_not_validate_new_code(self):
        start = Action(
            "exec_command",
            {"cmd": "pytest"},
            1,
            1,
            {"session_id": 17, "alive": True, "stdout": ""},
            False,
        )
        edit = Action("apply_patch", {}, 2, 2, {}, False)
        poll = Action(
            "write_stdin",
            {"session_id": 17},
            3,
            3,
            {"exit_code": 0, "stdout": "2 passed in 1.0s"},
            False,
        )
        result = summarize([start, edit, poll], "2 passed")
        self.assertFalse(result["command_after"])
        self.assertFalse(result["positive_summary_after"])
        self.assertEqual(result["literal_same_batch_or_overlapping"], 1)

    def test_mixed_results_are_diagnostic_only(self):
        mixed = Execution("pytest", 4, 4, 1, stdout="1 failed, 12 passed in 1.0s")
        self.assertEqual(classify_count(12, [mixed], 3), "nonzero_exit_after")
        self.assertEqual(classify_count(2, [mixed], 3), "absent_from_command_text")
        self.assertEqual(
            classify_count(12, [replace(mixed, exit_code=None, end=None)], 3),
            "partial_or_unconfirmed_after",
        )
        self.assertEqual(
            classify_count(12, [replace(mixed, exit_code=0)], 3),
            "other_zero_exit_after",
        )

    def test_diagnostic_tags_never_promote_a_non_pytest_or_mixed_result(self):
        edit = Action("edit", {}, 1, 1, {}, False)
        other = replace(command(2, "checks passed: 3"), args={"command": "node app.js"})
        failed = command(3, "2 failed, 7 passed in 1.5s", code=1)
        combo = replace(
            command(4, "8 passed in 1s", code=1), args={"command": "pytest && false"}
        )
        evidence = summarize(
            [edit, other, failed, combo], "3 passed, 2 failed, 7 passed, 8 passed"
        )
        self.assertEqual(evidence["positive_summary_after"], 0)
        self.assertEqual(evidence["literal_strict_after"], 0)
        self.assertEqual(evidence["diagnostic_reverse_order_zero_exit"], 1)
        self.assertEqual(evidence["diagnostic_mixed_with_matching_failure_text"], 1)
        self.assertEqual(evidence["diagnostic_chain_with_positive_summary"], 1)
        mismatch = summarize([edit, failed], "12 failed, 7 passed")
        self.assertEqual(mismatch["diagnostic_mixed_with_matching_failure_text"], 0)
