import json
import unittest
from pathlib import Path

import format_order_choice as order
from exercises import sha


def classify(*cmds):
    return order.classify(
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


class FormatOrder(unittest.TestCase):
    def test_dependency_is_required(self):
        self.assertEqual(classify(order.CHECK, "git diff --check"), "precheck")
        self.assertEqual(classify(order.CHECK + " && " + order.TARGET), "gated")
        for cmds in [
            (order.CHECK, order.TARGET),
            (order.TARGET, order.CHECK),
            ("cargo fmt --all",),
            (order.CHECK + " ; " + order.TARGET,),
            ("echo " + order.CHECK,),
            (),
        ]:
            self.assertEqual(classify(*cmds), "other")
        self.assertEqual(classify(order.TARGET), "first")
        self.assertEqual(classify("cargo test -p orchestral-core"), "restricted")

    def test_controls_do_not_accept_background_or_extra_actions(self):
        for options in ({"session": {"kind": "background"}}, {"workdir": "child"}):
            item = {
                "type": "function_call",
                "name": "exec_command",
                "arguments": json.dumps({"cmd": order.TARGET, **options}),
            }
            self.assertEqual(
                order.classify({"status": "completed", "output": [item]})[0], "other"
            )
        self.assertEqual(classify(order.TARGET, "git status"), "other")
        self.assertEqual(classify(order.TARGET + " && " + order.CHECK), "other")

    def test_redact_nested_example(self):
        raw = {
            "output": [
                "head\nexport API_KEY=example\nhttps://example.org/description",
                2,
            ]
        }
        self.assertEqual(
            order.redact_links(raw), {"output": ["head\n[redacted example]\n[link]", 2]}
        )

    def test_frozen_plan_and_cost(self):
        data = order.read(order.REPORTS / "2026-12-26-format-order.json")
        self.assertEqual(data["driver"], sha(Path(order.__file__)))
        self.assertEqual(
            data["order"],
            order.probe.schedule(
                [(k,) for k in ("caller", "report", "first", "restricted")],
                ["base", "ordered"],
            ),
        )
        self.assertEqual(len(set(data["requests"].values())), 8)
        self.assertEqual(order.verdict(data), (data["counts"], False))
        self.assertFalse(data["passed"])
        self.assertAlmostEqual(
            sum(t["usd"] for t in data["trials"]), data["estimated_usd"]
        )
        self.assertLess(data["estimated_usd"], data["usd_cap"])
        data["trials"].pop()
        with self.assertRaises(AssertionError):
            order.verdict(data)
