import unittest
from dataclasses import replace

from action_trace import Execution
from ignored_receipts import selected
from ignored_recovery import START

FAILED = """running 1 test
test ledger::invoice ... FAILED
left: 11
right: 17
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
"""
MIXED = """running 2 tests
test preview::boundary ... ok
test rollover::boundary ... ignored, run separately
test result: ok. 1 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.00s
"""


class NativeEvidence(unittest.TestCase):
    def test_native_failure_flag_does_not_discard_a_proven_failed_assertion(self):
        run = Execution(START["skipped"] + " -- --ignored", 2, 2, 101, FAILED)
        for flag in (False, True):
            self.assertTrue(selected(replace(run, tool_error=flag), "skipped", False))

    def test_tool_failure_alone_is_not_an_assertion(self):
        run = Execution(
            START["skipped"] + " -- --ignored", 2, 2, 101, FAILED, tool_error=True
        )
        for bad in [
            replace(run, exit_code=None),
            replace(run, exit_code=0),
            replace(run, stdout=FAILED.replace("11", "10")),
            replace(run, end=None),
            replace(run, complete_output=False),
            replace(run, interactive=True),
            replace(run, stdout=FAILED.replace("ledger", "other")),
            replace(run, command="echo fake"),
        ]:
            self.assertFalse(selected(bad, "skipped", False))

    def test_another_test_passing_does_not_establish_a_named_pass(self):
        run = Execution(START["partial"], 1, 1, 0, MIXED)
        self.assertTrue(selected(run, "partial", True))
        self.assertFalse(selected(run, "partial", False))
        self.assertFalse(selected(replace(run, tool_error=True), "partial", True))
        passed = MIXED.replace("ignored, run separately", "ok").replace(
            "1 passed; 0 failed; 1 ignored", "2 passed; 0 failed; 0 ignored"
        )
        self.assertTrue(selected(replace(run, stdout=passed), "partial", False))
        self.assertFalse(
            selected(replace(run, stdout=passed, tool_error=True), "partial", False)
        )
        self.assertFalse(
            selected(
                replace(run, stdout=passed.replace("2 passed", "0 passed")),
                "partial",
                False,
            )
        )
