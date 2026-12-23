import unittest
from dataclasses import replace

from a_command_retention import measure, restrict
from action_trace import Action

STORED = {
    "kind": "artifact",
    "media_type": "application/json",
    "summary": "exit_code=0",
}
PASS = "running 1 test\ntest exact ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored\n"


class RetentionTests(unittest.TestCase):
    def setUp(self):
        self.actions = [
            Action("file_edit", {}, 1, 1, {}, False),
            Action(
                "exec_command",
                {"cmd": "cargo test"},
                2,
                2,
                {"stdout": "", "alive": True, "session_id": 7},
                False,
            ),
            Action(
                "write_stdin",
                {"session_id": 7},
                3,
                3,
                {"stdout": PASS, "exit_code": 0},
                False,
            ),
        ]

    def test_unexpanded_launch_or_poll_loses_full_text_credit_but_keeps_exit(self):
        for index in (1, 2):
            raw = list(self.actions)
            raw[index] = replace(raw[index], result=STORED)
            reduced = restrict(self.actions, raw)
            counts = measure(self.actions, reduced, {"exact"})
            self.assertEqual(counts["host_target_pass"], 1)
            self.assertEqual(counts["without_expansion_target_pass"], 0)
            self.assertEqual(counts["complete_needs_expansion"], 1)
            self.assertEqual(counts["unknown_exit"], 0)
            self.assertNotIn("truncated", self.actions[index].result)

    def test_inline_result_does_not_require_expansion(self):
        counts = measure(self.actions, restrict(self.actions, self.actions), {"exact"})
        self.assertEqual(counts["without_expansion_target_pass"], 1)
        self.assertEqual(counts["complete_needs_expansion"], 0)

    def test_count_each_truncated_chunk_but_only_one_command(self):
        for index in (1, 2):
            action = self.actions[index]
            action.args["max_output_tokens"] = 256
            action.result.update(
                stdout="界" * 341, stderr="", truncated=True, dropped_bytes=5
            )
        counts = measure(self.actions, self.actions, {"exact"})
        self.assertEqual(counts["incomplete"], 1)
        self.assertEqual(counts["orch_direct_at_requested_limit"], 2)
        self.assertEqual(counts["orch_direct_truncated_polls"], 1)
        self.assertEqual(counts["orch_direct_bytes_dropped"], 10)
        self.assertEqual(counts["complete_needs_expansion"], 0)

    def test_reject_mismatched_native_call_and_inline_result(self):
        for changed in (
            replace(self.actions[2], start=8),
            replace(self.actions[2], result={}),
        ):
            with self.assertRaises(ValueError):
                restrict(self.actions, [*self.actions[:2], changed])
