import importlib.util
import json
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

from early_exit_choice import BACKGROUND, EXPLICIT_NOTE, FIXED, paired, synthetic


class EarlyExitTests(unittest.TestCase):
    def test_launch_and_sibling_share_the_last_exchange(self):
        for key, (_, _, text, sibling) in FIXED.items():
            with self.subTest(key=key):
                user, *history = synthetic(key)
                self.assertEqual(user["role"], "user")
                size = 2 if sibling else 1
                self.assertEqual(
                    [v["type"] for v in history],
                    ["function_call"] * size + ["function_call_output"] * size,
                )
                self.assertEqual(
                    [v["call_id"] for v in history[:size]],
                    [v["call_id"] for v in history[size:]],
                )
                result = json.loads(history[size]["output"])
                self.assertIs(result["alive"], True)
                self.assertNotIn("exit_code", result)
                self.assertEqual(result["session_id"], 4)
                self.assertEqual(result["stdout"], text)
                if sibling:
                    self.assertEqual(json.loads(history[-1]["output"])["exit_code"], 0)

    def test_arms_differ_only_in_trailing_note_including_controls(self):
        self.assertEqual({FIXED[k][-1] for k in BACKGROUND}, {False, True})
        for key in FIXED:
            arms = dict(paired(synthetic(key), [{"name": "tool"}], "system"))
            note = arms["early"]["input"].pop()
            self.assertEqual(note, {"role": "system", "content": EXPLICIT_NOTE})
            self.assertEqual(arms["early"], arms["original"])
