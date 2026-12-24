import unittest

from action_trace import Action
from meter import quote
from observation_cost import by_previous, previous


class ObservationCostTest(unittest.TestCase):
    def test_mixed_actions_and_exact_commands(self):
        read = Action("file_read", {}, 1, 1)
        test = Action("exec_command", {"cmd": "cargo test -p client"}, 1, 1)
        filtered = Action("bash", {"command": "cargo test -p client route"}, 1, 1)
        self.assertEqual(previous([read, test], {"client"}), "package_test_mixed")
        self.assertEqual(previous([test, read], {"client"}), "package_test_mixed")
        self.assertEqual(previous([test], {"server"}), "other_test")
        self.assertEqual(previous([filtered], {"client"}), "other_test")
        self.assertEqual(previous([read, read], set()), "file_read")
        self.assertEqual(
            previous(
                [read, Action("exec_command", {"cmd": "git status"}, 1, 1)], set()
            ),
            "file_read_mixed",
        )

    def test_shell_operators_do_not_count_as_dedicated_reads(self):
        for cmd, expected in (
            ("sed -n 1,5p x", "shell_reader"),
            ("cat x && git status", "compound_shell"),
            ("echo cat", "other"),
            ("cat x | wc", "compound_shell"),
        ):
            self.assertEqual(
                previous([Action("bash", {"command": cmd}, 1, 1)], set()), expected
            )

    def test_attribute_actual_response_after_action_and_restart_each_turn(self):
        model = "gpt-6-luna"

        def row(calls, n):
            usage = {
                "input_tokens": n,
                "output_tokens": 4,
                "input_tokens_details": {"cached_tokens": 1, "cache_write_tokens": 1},
                "output_tokens_details": {"reasoning_tokens": 1},
            }
            return {
                "calls": calls,
                "reserved_usd": 1,
                "usage": usage,
                "model": model,
                "estimated_usd": quote(model, usage),
            }

        first, follow = row(["read"], 18), row([], 35)
        result = by_previous([first, follow], [Action("read", {}, 0, 1)], model, set())
        self.assertEqual(result["initial"]["uncached"], 17)
        self.assertEqual(result["file_read"]["uncached"], 34)
        self.assertEqual(
            result["file_read"]["nanodollars"], round(follow["estimated_usd"] * 1e9)
        )
        self.assertEqual(set(by_previous([follow], [], model, set())), {"initial"})
        with self.assertRaisesRegex(ValueError, "pricing"):
            by_previous([{**follow, "estimated_usd": 0}], [], model, set())
        with self.assertRaisesRegex(ValueError, "inconsistent"):
            by_previous([first], [], model, set())
