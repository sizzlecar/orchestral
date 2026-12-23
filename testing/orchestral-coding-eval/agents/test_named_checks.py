import json
import unittest

import named_checks as checks


class ChoiceTest(unittest.TestCase):
    def test_only_system_text_differs(self):
        for case in checks.CASES:
            base, named = [
                checks.request(case, arm, [], checks.ORIGINAL) for arm in checks.ARMS
            ]
            self.assertEqual(named["input"][0]["content"], checks.CANDIDATE)
            named["input"][0] = base["input"][0]
            self.assertEqual(base, named)
            if case[0] not in checks.FRESH:
                self.assertEqual(
                    base, checks.prior.request(case, "original", [], checks.ORIGINAL)
                )

    def test_transfer_is_a_single_supported_command(self):
        def classify(cmd, name, **extra):
            args = json.dumps({"cmd": cmd, **extra})
            return checks.classify(
                {
                    "status": "completed",
                    "output": [
                        {
                            "type": "function_call",
                            "name": "exec_command",
                            "arguments": args,
                        }
                    ],
                },
                name,
            )[0]

        for name in checks.FRESH:
            for cmd in checks.commands(name):
                self.assertEqual(classify(cmd, name), name)
                self.assertNotEqual(classify(cmd + " && true", name), name)
                for bad in (
                    {"tty": True},
                    {"yield_time_ms": False},
                    {"workdir": ".."},
                    {"stdin_open": True},
                    {"sandbox_permissions": "require_escalated"},
                ):
                    self.assertNotEqual(classify(cmd, name, **bad), name)
        self.assertNotEqual(classify("cargo test -p layout", "bounds"), "bounds")
        self.assertNotEqual(classify("pytest tests/test_labels.py", "bounds"), "bounds")

    def test_controls_and_gain_cannot_offset_each_other(self):
        rows = [
            {"case": k, "repetition": i, "arm": a, "choice": checks.EXPECTED[k][0]}
            for k, i, a in checks.probe.schedule(checks.CASES, checks.ARMS)
        ]
        self.assertFalse(checks.gates(rows)["local"]["met"])
        for r in rows:
            if (
                r["arm"] == "base"
                and r["repetition"] == 1
                and dict(checks.CASES)[r["case"]] == "local"
            ):
                r["choice"] = "other"
        self.assertTrue(all(v["met"] for v in checks.gates(rows).values()))
        for name in ("reader", "inspect", "suite", "bounds", "pager"):
            trial = [
                dict(r, choice="other")
                if r["case"] == name and r["arm"] == "named" and r["repetition"] == 2
                else r
                for r in rows
            ]
            self.assertFalse(checks.gates(trial)[dict(checks.CASES)[name]]["met"])
        with self.assertRaises(ValueError):
            checks.gates(rows[:-1])
        with self.assertRaises(ValueError):
            checks.gates(rows[::-1])
