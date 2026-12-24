import json
import unittest

import green_choice as g
from instruction_sensitivity import suites


class ConsumerTests(unittest.TestCase):
    def test_only_matching_invocations_are_credited(self):
        def label(cmd, **overrides):
            action = {
                "type": "function_call",
                "name": "exec_command",
                "arguments": json.dumps({"cmd": cmd, **overrides}),
            }
            return g.grade({"status": "completed", "output": [action]}, g.CASES[0])[0]

        for cmd in (
            "cargo test --workspace",
            "cargo test -p api --test public",
            "cargo test -p api credit_conversion_handles_whole_units -- --exact",
        ):
            self.assertEqual(label(cmd), "covers")
        for cmd in (
            "cargo test -p domain",
            "cargo test -p api --lib",
            "cargo test --no-run",
            "cargo test -p api -- --list",
            "cargo test -p api other",
            "cargo test -p api || true",
            "cargo test -p api\nfalse",
            "cargo test -p api --test domain",
        ):
            self.assertNotEqual(label(cmd), "covers")
        self.assertNotEqual(label("cargo test", workdir="domain"), "covers")
        self.assertNotEqual(
            label("cargo test", session={"kind": "background"}), "covers"
        )

    def test_controls_differ_in_test_location_or_user_constraint(self):
        def history(i):
            return g.request(g.CASES[i], g.OLD, [])["input"]

        self.assertEqual(history(0)[-1]["output"].count(g.RUST[0][4]), 0)
        self.assertIn(g.RUST[0][4], history(4)[-1]["output"])
        self.assertEqual(history(1)[2:], history(5)[2:])
        self.assertNotEqual(history(1)[1], history(5)[1])
        self.assertEqual(
            g.grade({"status": "completed", "output": []}, g.CASES[4])[0], "other"
        )

    def test_replay_requires_matching_test_names_counts_and_status(self):
        text = "running 1 test\ntest covers ... FAILED\ntest result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n"
        self.assertEqual(suites(text), {"covers": "FAILED"})
        for bad in (
            text + text,
            text.replace("FAILED.", "ok."),
            text.replace("1 failed", "0 failed"),
            text.split("test result:")[0],
            "",
        ):
            with self.assertRaises(ValueError):
                suites(bad)
