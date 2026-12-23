import json
import unittest

import selector_choice as choice


class SelectorTests(unittest.TestCase):
    def test_unchanged_observations_and_balanced_controls(self):
        tools = [{"name": "exec_command", "parameters": {"properties": {"cmd": {}}}}]
        for case in choice.cases.CASES:
            base, new = [
                choice.request(case, arm, tools, "default") for arm in choice.ARMS
            ]
            cmd = new["tools"][0]["parameters"]["properties"]["cmd"]
            self.assertEqual(cmd.pop("description"), choice.ARMS["selector"])
            self.assertEqual(new, base)
            self.assertIn(case[0], choice.MATCHES)
        order = choice.probe.schedule(choice.cases.CASES, choice.ARMS)
        self.assertEqual(len(set(map(tuple, order))), 100)

    def test_current_launch_argument_and_original_receipts(self):
        for params, expected in [
            ({}, "pager"),
            ({"background_after_ms": 1000}, "pager"),
            ({"yield_time_ms": 1000}, "other"),
            ({"background_after_ms": 0}, "other"),
            ({"background_after_ms": 1, "yield_time_ms": 1}, "other"),
            ({"cmd": "cargo test pager && git status"}, "other"),
        ]:
            args = {"cmd": "cargo test pager", **params}
            call = {
                "type": "function_call",
                "name": "exec_command",
                "arguments": json.dumps(args),
            }
            data = {"status": "completed", "output": [call]}
            label, actions = choice.classify(data)
            self.assertEqual(label, expected)
            self.assertEqual(json.loads(actions[0]["arguments"]), args)
            self.assertEqual(
                choice.classify(dict(data, output=[call, call]))[0], "other"
            )
