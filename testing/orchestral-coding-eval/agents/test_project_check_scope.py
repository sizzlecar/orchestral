import json
import unittest

from project_check_scope import REQUIRED, classify, command


def live_like(*commands):
    return {
        "status": "completed",
        "output": [
            {
                "type": "function_call",
                "name": "exec_command",
                "arguments": json.dumps({"cmd": cmd}),
            }
            for cmd in commands
        ],
    }


class ProjectScope(unittest.TestCase):
    def test_recognize_package_and_module_only(self):
        cmd = REQUIRED + " --lib model_retry::tests"
        self.assertEqual(command({"cmd": cmd}, "model_retry"), "module")
        for variant in (
            cmd + " -- --exact",
            cmd + " && true",
            cmd + " | cat",
            cmd + "::single",
            cmd + " --no-run",
            cmd + " --test other",
        ):
            self.assertEqual(command({"cmd": variant}, "model_retry"), "other")
        self.assertEqual(command({"cmd": cmd}, "envfile"), "other")
        self.assertEqual(
            command({"cmd": cmd, "workdir": "/elsewhere"}, "model_retry"), "other"
        )

    def test_mixed_proposals_and_required_checks(self):
        cmd = REQUIRED + " model_retry"
        self.assertEqual(classify(live_like(cmd, REQUIRED), "model_retry")[0], "broad")
        self.assertEqual(
            classify(live_like(cmd, "git diff"), "model_retry"),
            ("module", ["module", "other"]),
        )
        for case in ("consumers", "user_required", "project_required"):
            self.assertEqual(classify(live_like(REQUIRED), case)[0], "exact")
            self.assertEqual(classify(live_like(cmd), case)[0], "other")
            self.assertEqual(
                classify(live_like(REQUIRED, "git status"), case)[0], "other"
            )

    def test_stop_requires_completed_text_without_calls(self):
        data = live_like()
        self.assertEqual(classify(data, "stop")[0], "empty")
        data["output"].append(
            {
                "type": "message",
                "content": [{"type": "output_text", "text": "Changed."}],
            }
        )
        self.assertEqual(classify(data, "stop")[0], "reply")
        data["status"] = "incomplete"
        self.assertEqual(classify(data, "stop")[0], "incomplete")
