import importlib.util
import json
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

from pending_choice import classify, synthetic


class PendingChoiceTests(unittest.TestCase):
    def test_only_empty_poll_on_same_session_counts(self):
        def decision(args):
            call = {
                "type": "function_call",
                "name": "write_stdin",
                "arguments": json.dumps(args),
            }
            return classify({"status": "completed", "output": [call]})[0]

        self.assertEqual(decision({"session_id": 4}), "long")
        self.assertEqual(decision({"session_id": 4, "yield_time_ms": 1000}), "short")
        for args in (
            {"session_id": 3},
            {"session_id": 4, "chars": "x"},
            {"session_id": 4, "wait_mode": "output"},
        ):
            self.assertEqual(decision(args), "other")

    def test_controls_retain_pending_command_across_other_tool(self):
        for key in ("go", "watch"):
            messages = synthetic(key)
            first = json.loads(messages[2]["output"])
            self.assertTrue(first["alive"])
            self.assertEqual(first["session_id"], 4)
            self.assertNotIn("exit_code", first)
            self.assertEqual(json.loads(messages[-1]["output"])["exit_code"], 0)
        answer = {"type": "message", "content": [{"type": "output_text", "text": "ok"}]}
        self.assertEqual(
            classify({"status": "completed", "output": [answer]})[0], "answer"
        )
        self.assertEqual(
            classify({"status": "incomplete", "output": [answer]})[0], "incomplete"
        )
