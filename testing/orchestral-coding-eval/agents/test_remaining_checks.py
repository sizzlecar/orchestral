import importlib.util
import unittest
from copy import deepcopy
from dataclasses import replace

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

from action_trace import Action
from remaining_cases import verdict
from remaining_checks import (
    ADVISORY,
    ARMS,
    EARLY,
    EARLY_ORDER,
    MODEL,
    ORDER,
    WINDOW,
    intervention,
)
from remaining_review import verification


def output(name):
    return f"running 1 test\ntest {name} ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n"


class RemainingChecks(unittest.TestCase):
    def test_early_notice_is_only_added_to_the_first_request(self):
        original = {"input": [{"role": "user", "content": "task"}], "model": MODEL}
        early = deepcopy(original)
        self.assertEqual(intervention(early, 1, EARLY)["forwarded"], 3)
        self.assertEqual(early["input"].pop(), {"role": "system", "content": ADVISORY})
        self.assertEqual(early, original)
        for n in [2, 3]:
            item = {"role": "system", "content": WINDOW[4 - n]}
            current = {**original, "input": [*original["input"], item]}
            early = deepcopy(current)
            self.assertEqual(
                intervention(early, n, EARLY), intervention(current, n, "notice")
            )
            self.assertEqual(early, current)
        self.assertEqual(len(set(map(tuple, EARLY_ORDER))), 40)

    def test_only_advisory_can_be_removed(self):
        for index, marker in ((2, 2), (3, 1)):
            base = {
                "input": [{"role": "user", "content": "task"}],
                "model": MODEL,
                "tools": [{}],
            }
            original = deepcopy(base)
            original["input"].append({"role": "system", "content": WINDOW[marker]})
            self.assertEqual(
                intervention(original, index, ARMS[1])["forwarded"], marker
            )
            self.assertEqual(intervention(original, index, ARMS[0])["forwarded"], None)
            self.assertEqual(original, base)
            with self.assertRaises(ValueError):
                intervention(original, index, ARMS[1])
            original["input"].append(
                {"role": "system", "content": WINDOW[marker] + " more"}
            )
            with self.assertRaises(ValueError):
                intervention(original, index, ARMS[0])

    def test_neither_arm_removes_last_instruction(self):
        for arm in ARMS:
            body = {
                "input": [{"role": "system", "content": "No further tools can run."}],
                "model": MODEL,
                "tool_choice": "none",
            }
            prior = deepcopy(body)
            self.assertEqual(intervention(body, 4, arm)["forwarded"], 0)
            self.assertEqual(body, prior)
        self.assertEqual(len(ORDER), 40)
        self.assertEqual(len(set(map(tuple, ORDER))), 40)

    def test_same_batch_or_stale_tests_do_not_qualify(self):
        a = Action(
            "exec_command",
            {"cmd": "cargo test --offline"},
            2,
            2,
            {"exit_code": 0, "stdout": output("public_contract")},
            False,
        )
        self.assertEqual(verification([a], [0, 1, 1], 1), 2)
        for hist in ([0, 0, 1], [0, 1, 2], [0, 1, 2, 1], [1, 1, 1]):
            self.assertIsNone(verification([a], hist, 1))
        for edit in (
            {"exit_code": 1},
            {"stdout": "test result: ok. 0 passed;"},
            {"truncated": True},
        ):
            self.assertIsNone(
                verification([replace(a, result=a.result | edit)], [0, 1, 1], 1)
            )

    def test_behavior_requires_both_test_binaries(self):
        public = output("public_contract")
        both = public + output("boundary")
        self.assertTrue(verdict("variant", 0, both, "")["behavior"])
        for code, log in ((101, both), (0, public), (0, both + public)):
            self.assertFalse(verdict("variant", code, log, "")["behavior"])
