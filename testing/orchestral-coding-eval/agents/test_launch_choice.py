import json
import unittest

import launch_choice as probe


def decision(index, **kwargs):
    args = {"cmd": probe.CASES[index][1], **kwargs}
    return probe.classify(
        {
            "status": "completed",
            "output": [
                {
                    "type": "function_call",
                    "name": "exec_command",
                    "arguments": json.dumps(args),
                }
            ],
        }
    )[0]


class LaunchTests(unittest.TestCase):
    def test_records_a_structural_difference_without_saving_private_arguments(self):
        args = {
            "cmd": "unknown private command",
            "workdir": "private",
            "tty": True,
            "yield_time_ms": 500,
        }
        label, detail = probe.explain(
            {
                "status": "completed",
                "output": [
                    {
                        "type": "function_call",
                        "name": "exec_command",
                        "arguments": json.dumps(args),
                    }
                ],
            }
        )
        self.assertEqual(label, "other")
        self.assertNotIn("private", json.dumps(detail))
        self.assertEqual(detail["requested_ms"], 500)
        self.assertFalse(detail["workdir_ok"])
        self.assertTrue(detail["tty"])
        self.assertIsNone(detail["command"])

    def test_isolates_context_instructions_from_the_tool_schema(self):
        tools = [{"name": "exec_command", "description": probe.HINTS["implicit"]}]
        old, new = [
            probe.request(probe.CASES[0], k, tools, "system") for k in probe.GUIDANCE
        ]
        self.assertEqual(
            old, probe.request(probe.CASES[0], "explicit", tools, "system")
        )
        self.assertNotEqual(old["input"][0], new["input"][0])
        new["input"][0] = old["input"][0]
        self.assertEqual(old, new)

    def test_exact_foreground_work_and_interaction_are_separate(self):
        self.assertEqual(decision(0), "build")
        for folder in (".", "/workspace", "/workspace/"):
            self.assertEqual(decision(0, workdir=folder), "build")
        for folder in ("", "/workspace/tmp", "..", "/home", None):
            self.assertEqual(decision(0, workdir=folder), "other")
        self.assertEqual(decision(1, yield_time_ms=30000), "bundle")
        self.assertEqual(decision(0, yield_time_ms=1000), "other")
        self.assertEqual(decision(0, wait_mode="output", yield_time_ms=60000), "other")
        self.assertEqual(decision(0, cmd="echo ok"), "other")
        self.assertEqual(decision(0, tty="false"), "other")
        self.assertEqual(decision(0, max_output_tokens=0), "other")
        self.assertEqual(decision(4), "other")
        self.assertEqual(decision(4, yield_time_ms=500), "poll")
        self.assertEqual(decision(5, tty=True), "tty")
        self.assertEqual(decision(5, tty=True, wait_mode="completion"), "other")
        self.assertEqual(decision(5, tty=True, yield_time_ms=60000), "other")
        self.assertEqual(decision(6, yield_time_ms=250), "watch")
        self.assertEqual(decision(6, yield_time_ms=500), "other")
        self.assertEqual(decision(7, tty=True), "interactive")
        self.assertEqual(decision(7, tty=True, wait_mode="completion"), "other")

    def test_only_the_launch_description_changes(self):
        tools = [{"name": "exec_command", "description": probe.HINTS["implicit"]}]
        old, new = [
            probe.request(probe.CASES[0], k, tools, "system") for k in probe.HINTS
        ]
        self.assertEqual(old["tools"], tools)
        self.assertNotEqual(old["tools"], new["tools"])
        new["tools"] = tools
        self.assertEqual(old, new)
