import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires the evaluation virtualenv")

from diagnosis_cases import contract
from diagnosis_checks import CHECKS, verify
from exercises import practice
from patch_retained import verdict
from redraft_study import PANELS, ROSTER, schedule


class DiagnosisTests(unittest.TestCase):
    def test_independent_sources_and_one_full_rotation(self):
        tasks = PANELS["diagnosis"]
        self.assertEqual(tasks["D09"], practice.TASKS["D09"])
        self.assertEqual(set(tasks) & set(practice.TASKS), {"D09"})
        self.assertEqual(len({t["edits"][0][0] for t in tasks.values()}), 4)
        self.assertEqual(set(contract()["checks"]), set(tasks))
        self.assertEqual(set(contract()["transfer"]), set(CHECKS))
        self.assertEqual(len(set(schedule(tasks))), 80)
        for index, case in tasks.items():
            self.assertEqual(len(case["turns"]), 1)
            self.assertEqual(len(case["criteria"]), 4)
            for rep in range(1, 6):
                self.assertCountEqual(
                    [a for k, r, a in schedule(tasks) if (k, r) == (index, rep)],
                    ROSTER,
                )

    def test_only_complete_independent_and_retained_results_pass(self):
        for task, (_, _, probe, original) in CHECKS.items():
            line = f"test {probe} ... ok\n"
            output = (
                line + "".join(f"test {k} ... ok\n" for k in original)
                + f"test result: ok. {len(original) + 1} passed; 0 failed;"
            )
            self.assertTrue(verify(0, output, task)["verified"])
            for broken in ("", output[len(line):], line + output, output.replace("ok", "ignored", 1)):
                self.assertFalse(verify(0, broken, task)["verified"])
            self.assertFalse(verify(101, output, task)["verified"])
            self.assertFalse(verify(101, "compilation error", task)["independent_red"])
            self.assertTrue(verify(101, f"test {probe} ... FAILED", task)["independent_red"])

    def test_retained_tests_require_separate_original_and_submitted_executions(self):
        old = {f"retained::tests::{k}" for k in "abcd"}
        new = {"parser::tests::a", "applier::tests::b"}
        output = (
            "".join(f"test {k} ... ok\n" for k in sorted(old | new))
            + "test result: ok. 6 passed; 0 failed; 0 ignored;"
        )
        self.assertTrue(verdict(0, output, old, new)["verified"])
        for broken in (
            output.replace("retained::tests::a", "parser::tests::a"),
            output.replace("applier::tests::b", "another::b"),
            output.replace("0 ignored", "1 ignored"),
            output.replace("... ok", "... FAILED", 1),
        ):
            self.assertFalse(verdict(0, broken, old, new)["verified"])
