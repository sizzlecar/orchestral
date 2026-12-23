import json
import unittest

from process_choice import CASES, DEFAULTS, SESSION, SUBSET, classify, request


class ProcessChoice(unittest.TestCase):
    def test_crossed_inspection_preserves_all_other_fields(self):
        from copy import deepcopy

        from process_history import flip

        for arm in ("native", "separate"):
            initial = {
                "input": [
                    {
                        "type": "function_call",
                        "name": "exec_command",
                        "arguments": json.dumps(
                            {"cmd": "pwd", "max_output_tokens": 1000},
                            separators=(",", ":"),
                        ),
                    },
                    {"role": "user", "content": "keep"},
                ]
            }
            body = flip(deepcopy(initial), arm)
            prior = body["input"][0]
            self.assertEqual(
                prior["name"], SESSION if arm == "separate" else "exec_command"
            )
            self.assertEqual(json.loads(prior["arguments"])["yield_time_ms"], 1000)
            self.assertEqual(flip(body, arm), initial)

    def choose(self, key, name=SESSION, arm="separate", **kwargs):
        cmd = next(c for k, c, _ in CASES if k == key)
        data = {
            "status": "completed",
            "output": [
                {
                    "type": "function_call",
                    "name": name,
                    "arguments": json.dumps({"cmd": cmd, **kwargs}),
                }
            ],
        }
        return classify(data, arm)[0]

    def test_short_wait_activation_and_foreground_default(self):
        for key in ("build", "lint"):
            self.assertEqual(self.choose(key, "exec_command"), key)
            self.assertEqual(self.choose(key, yield_time_ms=1000), "other")
            self.assertEqual(
                self.choose(key, "exec_command", yield_time_ms=60000), "other"
            )
            self.assertEqual(self.choose(key, arm="native"), "other")
        self.assertEqual(self.choose("tty", tty=True), "tty")
        self.assertEqual(self.choose("poll", yield_time_ms=500), "poll")
        self.assertEqual(
            self.choose("poll", yield_time_ms=500, stdin_open=True), "other"
        )

    def test_non_tty_input_requires_explicit_open_stdin(self):
        for k, d in (("pipe", 400), ("reader", 700)):
            self.assertEqual(self.choose(k, yield_time_ms=d, stdin_open=True), k)
            self.assertEqual(
                self.choose(
                    k, "exec_command", "native", yield_time_ms=d, stdin_open=True
                ),
                k,
            )
            for additional in (
                {},
                {"tty": True, "stdin_open": True},
                {"stdin_open": True, "chars": "a"},
                {"stdin_open": True, "max_output_tokens": False},
            ):
                self.assertEqual(self.choose(k, yield_time_ms=d, **additional), "other")

    def test_only_model_presentation_changes(self):
        tools = [
            {
                "name": "exec_command",
                "description": DEFAULTS,
                "parameters": {"properties": {key: {} for key in SUBSET | {"cmd"}}},
            },
            {"name": "write_stdin"},
        ]
        for i, c in enumerate(CASES):
            original = request(c, "native", tools, "same")
            split = request(c, "separate", tools, "same")
            self.assertEqual(original["tools"], tools)
            self.assertEqual(split["tools"][2], tools[1])
            self.assertEqual(split["tools"][1]["parameters"], tools[0]["parameters"])
            self.assertEqual(
                set(split["tools"][0]["parameters"]["properties"]), {"cmd"}
            )
            if i < 8:
                self.assertEqual(split["input"][2]["name"], SESSION)
                split["input"][2]["name"] = "exec_command"
            self.assertEqual(original["input"], split["input"])
