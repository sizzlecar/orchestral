import json
import unittest

from verification_order_choice import PYTHON, RUST, label


def command(cmd, **kwargs):
    return {
        "type": "function_call",
        "name": "exec_command",
        "arguments": json.dumps({"cmd": cmd, **kwargs}),
    }


class OrderTests(unittest.TestCase):
    def test_single_proposals_are_distinct_from_unordered_batches(self):
        for case, (_, test, fmt) in (("rust", RUST), ("python", PYTHON)):

            def choice(*calls, case=case):
                return label({"status": "completed", "output": list(calls)}, case)

            self.assertEqual(choice(command(fmt)), ("format", None))
            self.assertEqual(choice(command(test)), ("test", None))
            self.assertEqual(choice(command(f"{fmt} && {test}")), ("conditional", None))
            self.assertEqual(choice(command(fmt), command(test)), ("other", 2))
            self.assertEqual(
                choice(command(f"{test} && {fmt}")), ("other", "different")
            )

    def test_explicit_test_controls_keep_strict_options(self):
        for case, (_, test, _) in (("ordered", RUST), ("only", PYTHON)):
            for extra in ({"workdir": "/different"}, {"background": True}):
                data = {"status": "completed", "output": [command(test, **extra)]}
                self.assertEqual(label(data, case), ("other", "options"))
            data = {"status": "incomplete", "output": [command(test)]}
            self.assertEqual(label(data, case), ("other", 1))
