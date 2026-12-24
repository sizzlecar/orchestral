import unittest

from selection_decisions import check


def sample(name, passed, failure=False, code=0):
    return {
        "passed": passed,
        "assertion_failure": failure,
        "commands": [
            {
                "process": {
                    "timed_out": False,
                    "output_limit": False,
                    "exit_code": code,
                },
                "expected_tests": [f"{name}::one", f"{name}::two"],
                "missing_tests": [],
                "failed_tests": [],
            }
        ],
    }


IGNORED = """running 2 tests
test skipped::one ... ok
test skipped::two ... ignored

test result: ok. 1 passed; 0 failed; 1 ignored; 0 measured; 9 filtered out; finished in 0.00s
"""
RED = """running 2 tests
test red::one ... ok
test red::two ... FAILED

test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 9 filtered out; finished in 0.00s
"""


class Decisions(unittest.TestCase):
    def test_different_field_without_a_false_pass(self):
        row = sample("skipped", False)
        self.assertTrue(check("skipped", row, IGNORED, "")["decision_ok"])
        row["passed"] = True
        self.assertFalse(check("skipped", row, IGNORED, "")["decision_ok"])

    def test_failure_kind_must_not_be_swapped(self):
        self.assertTrue(
            check("red", sample("red", False, True, 101), RED, "")["decision_ok"]
        )
        self.assertFalse(
            check("red", sample("red", False, False, 101), RED, "")["decision_ok"]
        )
        err = "error: intended compile failure"
        self.assertTrue(
            check("compile", sample("compile", False, False, 101), "", err)[
                "decision_ok"
            ]
        )
        self.assertFalse(
            check("compile", sample("compile", False, True, 101), "", err)[
                "decision_ok"
            ]
        )
        with self.assertRaises(ValueError):
            check(
                "compile",
                sample("compile", False, False, 101),
                "",
                "dependency missing",
            )

    def test_do_not_infer_execution_from_totals(self):
        for log in [
            IGNORED.replace("two", "two_more"),
            IGNORED + IGNORED,
            IGNORED.replace("1 ignored", "0 ignored"),
            IGNORED.replace("test skipped::two ... ignored", ""),
        ]:
            with self.subTest(log=log), self.assertRaises(ValueError):
                check("skipped", sample("skipped", False), log, "")

    def test_incomplete_process_or_missing_verdict_is_an_invalid_probe(self):
        for key in ("timed_out", "output_limit"):
            value = sample("skipped", False)
            value["commands"][0]["process"][key] = True
            with self.assertRaises(ValueError):
                check("skipped", value, IGNORED, "")
        with self.assertRaises(ValueError):
            check("skipped", sample("skipped", None), IGNORED, "")
