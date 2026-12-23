import importlib.util
import unittest
from copy import deepcopy

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

from a_campaign import rotation
from a_panel import combine, summary


def row(rep, passed, requests):
    return {
        "task": "task",
        "repetition": rep,
        "status": "passed" if passed else "failed",
        "usage": {
            "issues": [],
            "uncached": 50,
            "usd": requests / 100,
            "observed": {"requests": requests, "reasoning": None},
        },
        "patch": True,
        "delivered": passed,
        "automated": passed,
        "timeout": not passed,
        "fraction": 0.3 if passed else 1.1,
        "ms": 100 if passed else 400,
        "inspection_mutation": False,
    }


class PanelTests(unittest.TestCase):
    def setUp(self):
        clients = ["orch", "pi", "opencode"]
        order = [list(x) for x in rotation(["task"], clients)]
        self.plan = {
            "clients": clients,
            "order": order,
            "usd_cap": 1,
            "max_requests": 30,
        }
        self.amendment = {"original": "frozen", "index": 13, "order": order[12:]}
        shared = {
            "measurement_complete": True,
            "versions": ["model"],
            "clients": clients,
        }
        self.original = {
            "registration": "frozen",
            "mechanical": {
                **shared,
                "attempts": {
                    a: [row(n, True, 1) for n in range(1, 6)] for a in clients
                },
            },
        }
        self.replay = {
            "replacement": {
                "mechanical": {
                    **shared,
                    "attempts": {a: [row(1, a != "orch", 2)] for a in clients},
                }
            },
            "observations": [
                {
                    "task": task,
                    "repetition": n,
                    "arm": a,
                    "verified": True,
                    "delivered": n != 5 or a != "orch",
                    "eligible_for_review": n != 5 or a != "orch",
                    "replacement": n == 5,
                }
                for task, n, a in order
            ],
            "charged_requests": 21,
            "charged_usd": 0.21,
        }

    def merge(self):
        return combine(self.plan, self.amendment, self.original, self.replay)

    def test_inferior_replacement_overrides_original_and_both_charged(self):
        snapshot = deepcopy(self.original)
        arms, costs = self.merge()
        self.assertEqual(self.original, snapshot)
        self.assertEqual(
            costs["charged"], {"attempts": 18, "requests": 21, "estimated_usd": 0.21}
        )
        self.assertEqual(costs["admitted"]["estimated_usd"], 0.18)
        self.assertEqual(costs["excluded"]["requests"], 3)
        for rows in arms.values():
            self.assertEqual([r["repetition"] for r in rows], [1, 2, 3, 4, 5])
            self.assertEqual(rows[-1]["usage"]["observed"]["requests"], 2)
        report = summary(arms["orch"], ["task"])
        self.assertEqual(report["rates"], {"pass@1": 0.8, "pass^3": 0.4, "pass@3": 1})
        self.assertEqual(report["patch_passed_delivery_failed"], 1)
        self.assertEqual(report["usd"]["per_success"], 0.015)
        self.assertEqual(report["all_attempts_ms"]["0.95"], 400)
        self.assertIsNone(report["meter"]["reasoning"])

    def test_missing_duplicate_or_changed_replacement_rejected(self):
        new = self.replay["replacement"]["mechanical"]
        saved = deepcopy(new)
        for invalid in ([], [row(1, True, 2)] * 2, [row(5, True, 2)]):
            new["attempts"]["pi"] = invalid
            with self.assertRaisesRegex(ValueError, "attempt"):
                self.merge()
        self.replay["replacement"]["mechanical"] = {**saved, "versions": ["changed"]}
        with self.assertRaisesRegex(ValueError, "identity"):
            self.merge()

    def test_divergent_delivery_and_cost_receipts_rejected(self):
        self.replay["observations"][-1]["replacement"] = False
        with self.assertRaisesRegex(ValueError, "observation"):
            self.merge()
        self.replay["observations"][-1]["replacement"] = True
        self.replay["charged_requests"] = 18
        with self.assertRaisesRegex(ValueError, "charges"):
            self.merge()
        self.replay["charged_requests"] = 21
        self.plan["usd_cap"] = 0.20
        with self.assertRaisesRegex(ValueError, "charges"):
            self.merge()
