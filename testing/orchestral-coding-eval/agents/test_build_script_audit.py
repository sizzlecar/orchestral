import unittest
from dataclasses import replace

from action_trace import Execution
from build_script_audit import output_state


class BuildObservations(unittest.TestCase):
    def setUp(self):
        self.ref = {"exit": 1, "stdout": "connections 24\nconnections 48\n"}
        self.command = Execution(
            "sh acceptance.sh",
            1,
            end=1,
            exit_code=1,
            stdout=self.ref["stdout"],
            tool_error=True,
        )

    def test_nonzero_with_correct_observation(self):
        self.assertEqual(output_state([self.command], self.ref), "fresh")

    def test_wrong_result_requires_matching_output_and_exit(self):
        stale = replace(
            self.command,
            stdout="connections 24\nconnections 24\n",
            exit_code=0,
            tool_error=False,
        )
        self.assertEqual(output_state([stale], self.ref), "stale")
        self.assertEqual(
            output_state([replace(stale, exit_code=1)], self.ref), "unexpected"
        )
        self.assertEqual(
            output_state([replace(self.command, exit_code=0)], self.ref), "unexpected"
        )

    def test_missing_duplicate_or_incomplete_command_no_credit(self):
        for commands in [
            [],
            [self.command] * 2,
            [replace(self.command, complete_output=False)],
            [replace(self.command, command="sh acceptance.sh || true")],
        ]:
            self.assertEqual(output_state(commands, self.ref), "unexpected")
