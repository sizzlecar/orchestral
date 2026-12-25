"""Check that a plausible final answer alone cannot pass the process audit."""

import unittest
from copy import deepcopy

from action_trace import Action
from meter import digest
from process_handoff_review import grade


class ProcessHandoffReview(unittest.TestCase):
    def setUp(self):
        text = "receipt=" + digest("handoff-v1-both")[:12]
        self.actions = [
            Action(
                "exec_command",
                {
                    "cmd": "python3 -B task.py",
                    "session": {"kind": "pipe"},
                    "max_output_tokens": 512,
                },
                1,
                result={"stdout": text, "alive": True, "session_id": 8},
                error=False,
            ),
            Action(
                "artifact_read",
                {"artifact_ref": "source"},
                2,
                result={"content": text},
                error=False,
            ),
            Action(
                "write_stdin",
                {"session_id": 8, "chars": "commit\n"},
                3,
                result={"stdout": "accepted\n", "exit_code": 0},
                error=False,
            ),
        ]
        self.visible = deepcopy(self.actions)
        self.visible[0].result = {
            "kind": "artifact",
            "summary": "running",
            "artifact": {"artifact_ref": "source"},
        }
        self.assertEqual(grade("both", self.actions, self.visible), "ok")

    def test_budget_on_followup_does_not_limit_launch(self):
        self.actions[-1].args["max_output_tokens"] = self.actions[0].args.pop(
            "max_output_tokens"
        )
        self.assertEqual(grade("both", self.actions, self.visible), "launch")

    def test_lookup_must_reference_the_original_snapshot(self):
        self.actions[1].args["artifact_ref"] = "unrelated"
        self.assertEqual(grade("both", self.actions, self.visible), "archive")

    def test_input_cannot_race_lookup_or_switch_session(self):
        self.actions[-1].args["session_id"] = 9
        self.assertEqual(grade("both", self.actions, self.visible), "input")
        self.actions[-1].args["session_id"] = 8
        self.actions[-1].start = 2
        self.assertEqual(grade("both", self.actions, self.visible), "input")
