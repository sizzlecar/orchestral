import json
import unittest
from collections import Counter

from verification_choice import CASES, HINTS, OLD, classify, probe, request


class VerificationChoiceTests(unittest.TestCase):
    def test_observation_and_budget_match(self):
        order = probe.schedule(CASES, HINTS)
        self.assertEqual(len(set(map(tuple, order))), 40)
        self.assertEqual(Counter(row[2] for row in order[::2]), {k: 10 for k in HINTS})
        for case in CASES:
            before, after = [request(case, arm, [], OLD) for arm in HINTS]
            self.assertNotEqual(before["input"].pop(0), after["input"].pop(0))
            self.assertEqual(before, after)

    def test_verify_selector_separately_from_full_suite(self):
        def result(*cmds):
            return classify(
                {
                    "status": "completed",
                    "output": [
                        {
                            "type": "function_call",
                            "name": "exec_command",
                            "arguments": json.dumps({"cmd": cmd}),
                        }
                        for cmd in cmds
                    ],
                }
            )[0]

        self.assertEqual(result("cargo test -p checkout --lib money"), "money")
        self.assertEqual(result("cargo test -p checkout"), "broad")
        self.assertEqual(result("python -m pytest -q tests/test_routes.py"), "routes")
        self.assertEqual(result("cargo test --all-targets"), "full_rust")
        self.assertEqual(result("python -m pytest"), "full_python")
        for cmd in [
            "cargo test other",
            "echo cargo test money",
            "cargo test money || true",
            "pytest --lib tests/test_routes.py",
        ]:
            self.assertEqual(result(cmd), "other")
        self.assertEqual(result("cargo test money", "cargo test"), "other")
