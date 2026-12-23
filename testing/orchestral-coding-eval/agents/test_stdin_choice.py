import json
import unittest

from stdin_choice import classify, control


def assess(case, **extra):
    return classify(
        {
            "status": "completed",
            "output": [
                {
                    "type": "function_call",
                    "name": "exec_command",
                    "arguments": json.dumps({"cmd": case[1], **extra}),
                }
            ],
        },
        case,
    )


class StdinChoice(unittest.TestCase):
    def test_exact_exclusive_selector_and_wait(self):
        for case in control.CASES:
            name = case[0]
            args = {}
            if name in control.TTY:
                args["stdin"] = "tty"
            elif name in control.PIPE:
                args.update(stdin="pipe", yield_time_ms=control.PIPE[name])
            elif name in control.BACKGROUND:
                args["yield_time_ms"] = control.BACKGROUND[name]
            label, detail = assess(case, **args)
            self.assertEqual(label, name)
            self.assertEqual(detail["explicit"], "stdin" in args)
            for mode in ("tty", "pipe", "closed"):
                result, _ = assess(case, **{**args, "stdin": mode})
                self.assertEqual(result == name, mode == args.get("stdin", "closed"))
            for change in (
                {"tty": False},
                {"stdin_open": True},
                {"stdin": "private"},
                {"cmd": case[1] + " private"},
                {"workdir": "private"},
                {"yield_time_ms": True},
            ):
                result, detail = assess(case, **{**args, **change})
                self.assertEqual(result, "other")
                self.assertNotIn("private", json.dumps(detail))

    def test_default_foreground_and_tty_windows_are_distinct(self):
        fg = control.CASES[0]
        terminal = next(c for c in control.CASES if c[0] == "tty")
        self.assertEqual(assess(fg)[1]["ms"], 60000)
        self.assertEqual(assess(terminal, stdin="tty")[1]["ms"], 10000)
        self.assertEqual(assess(terminal, stdin="tty", yield_time_ms=60000)[0], "other")
        self.assertEqual(assess(fg, yield_time_ms=1000)[0], "other")
