import json
import unittest

from window_choice import classify, launch, request


class WindowChoiceTests(unittest.TestCase):
    def decide(self, command, arm="grouped", **args):
        data = {
            "status": "completed",
            "output": [
                {
                    "type": "function_call",
                    "name": "exec_command",
                    "arguments": json.dumps({"cmd": command, **args}),
                }
            ],
        }
        return classify(data, arm)[0]

    def test_same_time_and_mode_requirements_for_both_schemas(self):
        for name, cmd, _ in launch.CASES:
            tty = name in ("interactive", "tty")
            ms = {"watch": 250, "poll": 500}.get(name, 10000 if tty else 30000)
            original = self.decide(cmd, "native", tty=tty, yield_time_ms=ms)
            self.assertEqual(name, original)
            self.assertEqual(name, self.decide(cmd, tty=tty, wait={"max_ms": ms}))
            self.assertEqual(
                "other",
                self.decide(cmd, tty=tty, wait={"max_ms": ms + 1 if tty else ms - 1}),
            )

    def test_unavailable_fields_cannot_satisfy_case(self):
        command = launch.CASES[0][1]
        for args in [
            {"wait": None},
            {"wait": {"max_ms": True}},
            {"wait": {"until": "completion", "max_ms": 0}},
            {"wait": {"timeout": 60000}},
            {"wait_mode": "completion"},
            {"yield_time_ms": 60000},
            {"stdin_open": True},
        ]:
            self.assertEqual("other", self.decide(command, **args))
        self.assertEqual(
            "other", self.decide(command, "native", wait={"max_ms": 60000})
        )

    def test_prior_inspection_same_delay_and_unchanged_polling_tool(self):
        tools = [
            {
                "name": "exec_command",
                "description": launch.HINTS["implicit"],
                "parameters": {"properties": {"wait_mode": {}, "yield_time_ms": {}}},
            },
            {"name": "write_stdin"},
        ]

        def build(arm):
            return request(launch.CASES[0], arm, tools, "same")

        candidate = build("grouped")
        original = build("native")
        self.assertEqual(candidate["tools"][1], original["tools"][1])
        self.assertEqual(original["tools"], tools)
        for body in (original, candidate):
            history = body["input"][2]
            args = json.loads(history.pop("arguments"))
            self.assertEqual(
                args.get("yield_time_ms", args.get("wait", {}).get("max_ms")), 1000
            )
        self.assertEqual(candidate["input"], original["input"])
