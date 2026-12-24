"""Check the registered metadata and the model/tool boundary together."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import reproduction_cases
from action_trace import Action
from diagnosis_transfer import reproduction_evidence, request_gap
from exercises import sha


def command(step, name, failed=True):
    status = "FAILED" if failed else "ok"
    output = (
        f"running 1 test\ntest {name} ... {status}\n"
        f"test result: {status}. {int(not failed)} passed; {int(failed)} failed; 0 ignored;"
    )
    return Action(
        "exec_command",
        {"cmd": "cargo test -p placeholder"},
        step,
        step + 1,
        {"stdout": output, "exit_code": 101 if failed else 0},
        False,
    )


class ReproductionEvidence(unittest.TestCase):
    def setUp(self):
        self.plan = dict(panel="reproduction", **reproduction_cases.contract())
        self.tasks = reproduction_cases.cases()
        self.task = next(iter(self.tasks.values()))
        self.name = self.plan["retained_tests"][self.task["id"]][3][0]
        self.edit = Action("file_edit", {"path": "src/lib.rs"}, 4, 5, {}, False)

    def observe(self, *groups, detected=None, override=None):
        actions = [a for group in groups for a in group]
        calls = [
            {"reserved_usd": 0.1, "calls": [a.tool for a in group]} for group in groups
        ]
        with (
            patch("diagnosis_transfer.load", return_value=actions),
            patch("diagnosis_transfer.calls_in_order", return_value=override or calls),
            patch(
                "diagnosis_transfer.read",
                return_value={"fault": {"failed": ["tests::added"]}},
            ),
        ):
            return reproduction_evidence(
                self.plan,
                self.task,
                Path("attempt"),
                "baseline",
                Path("checks.json"),
                detected,
            )

    def test_incomplete_request_can_coexist_with_deferred_scope(self):
        with tempfile.TemporaryDirectory() as tmp:
            file = Path(tmp) / "invoice"
            file.write_text("frozen bytes")
            review = {"incomplete_metering": sha(file)}
            invoice = {"total_estimated_usd": None}
            entry = {"usage": {"issues": ["missing request identity"]}}
            result = request_gap(self.plan, entry, review, file, invoice)
            self.assertIsNone(result["reproduction"])
            self.assertIn("incomplete", result["reproduction_pending"])
            self.assertIsNone(
                request_gap(self.plan, {"usage": {"issues": []}}, review, file, invoice)
            )
            for row, meta, receipt in [
                (entry, {}, invoice),
                (entry, review, {"total_estimated_usd": 0}),
                ({"usage": {"issues": ["other"]}}, review, invoice),
            ]:
                with self.assertRaisesRegex(ValueError, "request gap"):
                    request_gap(self.plan, row, meta, file, receipt)

    def test_registered_panel_only_retains_original_test_names(self):
        for name, task in self.tasks.items():
            self.task = task
            _, _, independent, original = self.plan["retained_tests"][name]
            for test in [*original, independent]:
                with self.subTest(case=name, test=test):
                    result = self.observe(
                        [command(1, test)], [self.edit], [command(7, test, False)]
                    )
                    self.assertEqual(
                        result["reproduction"]["same_name_passed_later"],
                        [test] if test in original else [],
                    )

    def test_failure_and_edit_in_one_request_cannot_demonstrate_reproduction(self):
        result = self.observe(
            [command(1, self.name), self.edit], [command(7, self.name, False)]
        )
        self.assertEqual(result["reproduction"]["named_failures_before"], [])

    def test_check_coissued_with_edit_cannot_demonstrate_later_confirmation(self):
        result = self.observe(
            [command(1, self.name)], [self.edit, command(7, self.name, False)]
        )
        self.assertEqual(
            result["reproduction"]["retained_or_independently_sensitive"], [self.name]
        )
        self.assertEqual(result["reproduction"]["same_name_passed_later"], [])

    def test_poll_receiving_failure_in_edit_request_cannot_inform_it(self):
        launch = command(0, self.name)
        start = Action(
            "exec_command",
            launch.args,
            0,
            1,
            {"alive": True, "session_id": 9, "stdout": ""},
            False,
        )
        end = Action("write_stdin", {"session_id": 9}, 2, 3, launch.result, False)
        result = self.observe([start], [end, self.edit], [command(7, self.name, False)])
        self.assertFalse(result["reproduction"]["named_failures_before"])

    def test_new_test_requires_independent_sensitivity(self):
        test = "tests::added"
        for detected in [True, False, None]:
            result = self.observe(
                [command(1, test)],
                [self.edit],
                [command(7, test, False)],
                detected=detected,
            )
            self.assertEqual(
                result["reproduction"]["same_name_passed_later"],
                [test] if detected else [],
            )

    def test_unmatched_calls_are_unscored_and_explicitly_pending(self):
        result = self.observe(
            [command(1, self.name)],
            [self.edit],
            override=[{"reserved_usd": 0.1, "calls": ["exec_command"]}],
        )
        self.assertIsNone(result["reproduction"])
        self.assertIn("reproduction_pending", result)

    def test_malformed_retained_record_is_not_a_list_of_names(self):
        self.plan["retained_tests"][self.task["id"]][3] = "wrong"
        with self.assertRaises(ValueError):
            self.observe([self.edit])
