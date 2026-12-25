import unittest
from dataclasses import replace

from action_trace import Execution
from empty_followup import empty_count, followup

EMPTY = "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 7 filtered out; finished in 0.01s\n"
PASSED = "running 1 test\ntest target ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.02s\n"


class EmptyFollowup(unittest.TestCase):
    def setUp(self):
        self.empty = Execution("cargo test missing", 2, 4, 0, EMPTY)
        self.passed = Execution("cargo test target", 5, 6, 0, PASSED)

    def test_count_only_complete_empty_runs(self):
        self.assertEqual(empty_count(replace(self.empty, stdout=EMPTY * 3)), 3)
        for cmd in (
            replace(self.empty, stdout=EMPTY + PASSED),
            replace(self.empty, stderr=PASSED),
            replace(self.empty, stdout=EMPTY + "running 0 tests"),
            replace(self.empty, exit_code=101),
            replace(self.empty, interactive=True),
            replace(self.empty, complete_output=False),
            replace(self.empty, tool_error=True),
            replace(self.empty, command="cargo test missing | cat"),
        ):
            self.assertEqual(empty_count(cmd), 0)

    def test_target_must_be_in_later_batch_after_edit_and_confirmed(self):
        for revision, test in [
            (4, replace(self.passed, start=4)),
            (6, self.passed),
            (None, self.passed),
            (1, replace(self.passed, stdout=PASSED.replace("1 passed", "2 passed"))),
            (1, replace(self.passed, stdout=PASSED.replace("target", "other"))),
            (1, replace(self.passed, exit_code=1)),
        ]:
            self.assertIsNone(
                followup([self.empty, test], revision, {"target"})["target_pass"]
            )
        self.assertEqual(
            followup([self.empty, self.passed], 1, {"target"})["batches_to_target"], 2
        )
