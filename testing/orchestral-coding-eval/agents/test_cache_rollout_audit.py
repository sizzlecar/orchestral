import unittest
from types import SimpleNamespace

from cache_rollout import COMMANDS, EXPECTED
from cache_rollout_audit import compare


class RolloutEvidence(unittest.TestCase):
    def setUp(self):
        self.refs = ["interpreter 3.14.5\n" + pair for pair in EXPECTED]
        self.commands = [
            SimpleNamespace(
                command=name,
                start=i,
                end=i,
                complete_output=True,
                interactive=False,
                stdout=output,
                stderr="",
                exit_code=code,
            )
            for i, (name, output, code) in enumerate(
                zip(
                    COMMANDS,
                    ["deployed stable\n" + self.refs[0], "deployed next", self.refs[1]],
                    [1, 0, 1],
                    strict=True,
                ),
                1,
            )
        ]

    def test_equal_exit_codes_hide_stale_diagnostics(self):
        self.assertTrue(compare(self.commands, self.refs))
        self.commands[-1].stdout = self.refs[0]
        self.assertFalse(compare(self.commands, self.refs))

    def test_require_switch_to_finish_before_recheck(self):
        self.commands[1].end = 3
        with self.assertRaises(AssertionError):
            compare(self.commands, self.refs)

    def test_require_full_capture(self):
        self.commands[-1].complete_output = False
        with self.assertRaises(AssertionError):
            compare(self.commands, self.refs)
