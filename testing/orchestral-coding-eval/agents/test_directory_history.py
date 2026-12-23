import importlib.util
import json
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

import directory_history as subject


class HistoryTests(unittest.TestCase):
    def test_only_description_changes_and_prior_command_is_explicit(self):
        tools = [
            {
                "name": "exec_command",
                "parameters": {
                    "properties": {
                        "workdir": {"type": "string", "minLength": 1},
                        "yield_time_ms": {},
                    }
                },
            }
        ]
        for case in subject.CASES:
            a, b = [
                subject.request(case, arm, tools, "system")
                for arm in ("control", "candidate")
            ]
            props = b["tools"][0]["parameters"]["properties"]
            self.assertEqual(
                props["workdir"].pop("description"), subject.HINTS["candidate"]
            )
            self.assertEqual(a, b)
            self.assertEqual(
                json.loads(a["input"][-2]["arguments"])["workdir"], case[-2]
            )
            self.assertIn(case[1], a["input"][1]["content"])

    def test_requires_this_command_in_the_intended_directory(self):
        for case in subject.CASES:

            def pick(case=case, **args):
                call = {
                    "type": "function_call",
                    "name": "exec_command",
                    "arguments": json.dumps({"cmd": case[1], **args}),
                }
                return subject.classify(
                    {"status": "completed", "output": [call]}, case
                )[0]

            self.assertEqual(pick(workdir=case[-1], yield_time_ms=1000), "explicit")
            self.assertEqual(
                pick(), "omitted" if case[-1] == subject.ROOT else "wrong_directory"
            )
            self.assertEqual(pick(workdir="/other"), "wrong_directory")
            for bad in [
                {"cmd": "other"},
                {"tty": True},
                {"stdin_open": True},
                {"yield_time_ms": True},
                {"max_output_tokens": 0},
            ]:
                self.assertEqual(pick(**bad), "other")
