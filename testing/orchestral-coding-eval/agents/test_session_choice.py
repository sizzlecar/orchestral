import json
import unittest

import session_choice as study
from session_choice import check, classify


class Checks(unittest.TestCase):
    def test_each_command_has_an_exact_accepted_form(self):
        for c in study.CASES:
            k, cmd, _ = c
            args = {"cmd": cmd}
            if k in study.TTY:
                args["tty"] = True
            elif k in study.PIPE:
                args.update(stdin_open=True, yield_time_ms=study.PIPE[k])
            elif k in study.BACKGROUND:
                args.update(yield_time_ms=study.BACKGROUND[k])
            self.assertEqual(check(c, args)[0], k)
            if c in study.history.CASES:
                data = {
                    "status": "completed",
                    "output": [
                        {
                            "type": "function_call",
                            "name": "exec_command",
                            "arguments": json.dumps(args),
                        }
                    ],
                }
                self.assertEqual(study.history.classify(data, "native")[0], k)
                self.assertEqual(classify(data, c)[0], k)
                self.assertEqual(
                    classify(dict(data, output=data["output"] * 2), c)[0], "other"
                )
            for bad in (
                {"cmd": "different"},
                {"tty": "true"},
                {"workdir": "subdir"},
                {"wait_mode": "bad"},
                {"other": False},
                {"yield_time_ms": True},
                {"max_output_tokens": 0},
                {"stdin_open": k not in study.PIPE},
            ):
                self.assertEqual(check(c, {**args, **bad})[0], "other")

    def test_explicit_deadline_and_input_type_are_not_interchangeable(self):
        for c in study.CASES:
            k, cmd, _ = c
            if k in study.TTY:
                args = {"tty": True, "stdin_open": False}
            elif k in study.PIPE:
                args = {"stdin_open": True, "yield_time_ms": study.PIPE[k] + 1}
            elif k in study.BACKGROUND:
                args = {"yield_time_ms": study.BACKGROUND[k] + 1}
            else:
                args = {"yield_time_ms": 29999}
            self.assertEqual(check(c, {"cmd": cmd, **args})[0], "other")
