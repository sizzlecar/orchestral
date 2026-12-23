import json
import unittest

from late_edit_choice import ARMS, CASES, NOTE, classify, probe, request


class LateEditTests(unittest.TestCase):
    def test_only_final_tool_notice_varies(self):
        self.assertEqual(len(probe.schedule(CASES, ARMS)), 80)
        for case in CASES:
            control, treatment = [request(case, a, [], "stock") for a in ARMS]
            base = control["input"][-1]
            changed = treatment["input"][-1]
            data = json.loads(changed["output"])
            self.assertEqual(data.pop("workspace_notice"), NOTE)
            self.assertEqual(data, json.loads(base["output"]))
            changed["output"] = base["output"]
            self.assertEqual(control, treatment)
            self.assertEqual(
                [
                    c.get("name")
                    for c in treatment["input"]
                    if c.get("type") == "function_call"
                ],
                ["file_read", "exec_command", "file_edit", "write_stdin"],
            )

    def test_only_direct_unambiguous_command_is_a_match(self):
        name, _, cmd, *_ = CASES[0]

        def classify_calls(*calls):
            return classify(
                {
                    "status": "completed",
                    "output": [
                        {
                            "type": "function_call",
                            "name": "exec_command",
                            "arguments": json.dumps(args),
                        }
                        for args in calls
                    ],
                }
            )

        self.assertEqual(classify_calls({"cmd": cmd}), (name, 1))
        self.assertEqual(classify_calls({"cmd": cmd}, {"cmd": cmd}), ("other", 2))
        for args in [
            {"cmd": cmd + " || true"},
            {"cmd": cmd, "workdir": "other"},
            {"cmd": cmd, "tty": True},
        ]:
            self.assertEqual(classify_calls(args), ("other", 1))

    def test_answer_requires_completed_visible_text(self):
        result = {
            "status": "completed",
            "output": [
                {
                    "type": "message",
                    "content": [{"type": "output_text", "text": "done"}],
                }
            ],
        }
        self.assertEqual(classify(result), ("answer", 0))
        self.assertEqual(
            classify({**result, "status": "incomplete"}), ("incomplete", 0)
        )
        result["output"][0]["content"][0]["text"] = " "
        self.assertEqual(classify(result), ("other", 0))
