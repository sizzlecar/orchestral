import json
import unittest
from collections import Counter

from release_blind import sample
from release_blind_review import safe_attempt


class SelectionTest(unittest.TestCase):
    def test_no_score_or_file_order_dependency(self):
        tasks = {f"t{i}": {"turns": [0] * (1 + i // 8)} for i in range(16)}
        a, b = sample(tasks)
        for k, task in tasks.items():
            task["prior_passed"] = k not in (a, b)
        self.assertEqual(len(tasks[a]["turns"]), 1)
        self.assertEqual(len(tasks[b]["turns"]), 2)
        self.assertEqual(sample(dict(reversed(tasks.items()))), [a, b])
        del tasks[a]
        with self.assertRaises(ValueError):
            sample(tasks)


class PrivateEvidenceTest(unittest.TestCase):
    def example(
        self, delivered=True, behavior=True, changed=False, history=(True, True)
    ):
        row = {
            "task": "private-title",
            "client": "orch",
            "ms": 1990,
            "timeout": not delivered,
            "usage": {"observed": {"requests": 4}, "uncached": 400, "usd": 0.001},
        }
        case = {
            "verification": {"behavior": behavior, "transcript": "private-check"},
            "turn": 2,
            "delivery": delivered,
            "result_sha256": "a" * 64,
            "delta_sha256": "b" * 64,
        }
        return safe_attempt(
            "feature",
            row,
            case,
            Counter(secret="private-results"),
            list(history),
            changed,
        )

    def test_whitelist_omits_private_fields(self):
        result = self.example()
        self.assertNotIn("private", json.dumps(result))
        self.assertTrue(result["within_limits_and_behavior"])

    def test_independent_verification_not_inferred_from_delivery(self):
        for kwargs in ({"delivered": False}, {"behavior": False}, {"changed": True}):
            self.assertFalse(self.example(**kwargs)["within_limits_and_behavior"])
        for kwargs in (
            {"behavior": None},
            {"history": (True,)},
            {"changed": None},
            {"history": (True, None)},
        ):
            with self.assertRaises(ValueError):
                self.example(**kwargs)


class MeterReviewTest(unittest.TestCase):
    def report(self):
        from meter import PRICES
        from release_blind_review import charge

        data = {
            "provider_request_id": "private-request",
            "response_id": "private-response",
            "turn": 1,
            "index": 1,
            "ms": 3000,
            "usage": {
                "input_tokens": 1000,
                "input_tokens_details": {
                    "cached_tokens": 500,
                    "cache_write_tokens": 200,
                },
                "output_tokens": 100,
            },
            "estimated_usd": 0.00011,
            "calls": ["secret"],
        }
        return {
            "rates_per_million": PRICES["gpt-6-luna"],
            "model": "gpt-6-luna",
            "cap": 0.50,
            "estimated_usd": 0.00011,
            "per_turn": [600, 32, 4096],
            "attempts": [
                {
                    "charges": [charge(data)],
                    "requests": 1,
                    "attempted_turns": 1,
                    "uncached": 500,
                    "usd": 0.00011,
                }
            ],
        }

    def test_totals_and_privacy(self):
        from release_blind_review import reconcile_public

        report = self.report()
        reconcile_public(report)
        self.assertNotIn("secret", json.dumps(report))
        self.assertNotIn("private-", json.dumps(report))

    def test_mispriced_caching_missing_or_repeated_calls_fail(self):
        from release_blind_review import reconcile_public

        for action in ("drop", "duplicate", "rate", "invalid"):
            report = self.report()
            attempt = report["attempts"][0]
            if action == "drop":
                attempt["charges"].clear()
            elif action == "duplicate":
                report["attempts"].append(attempt)
                report["estimated_usd"] *= 2
            elif action == "rate":
                attempt["charges"][0]["write"] = 0
            else:
                attempt["charges"][0]["cached"] = 950
            with self.assertRaises(ValueError):
                reconcile_public(report)

    def test_release_receipts_and_scope(self):
        from pathlib import Path

        from release_blind_review import REG, reconcile_public

        path = Path(__file__).resolve().parents[1] / "reports"
        report = json.loads((path / "2026-12-26-release-blind.json").read_text())
        self.assertEqual(report["registration"], REG)
        reconcile_public(report)
        rows = report["attempts"]
        self.assertEqual(
            Counter((r["stratum"], r["arm"]) for r in rows),
            Counter(
                (s, a)
                for s in ("repair", "feature")
                for a in ("orch", "pi", "opencode")
            ),
        )
        self.assertEqual(sum(row["requests"] for row in rows), 67)
        for row in rows:
            repair = row["stratum"] == "repair"
            self.assertEqual(row["scope_rejection"], repair)
            self.assertEqual(row["within_limits_and_behavior"], not repair)
            if repair:
                counts = {"pytest": 4}
                if row["arm"] != "orch":
                    counts["bytecode"] = 5
                self.assertEqual(row["out_of_scope"], counts)
            else:
                self.assertIs(row["inspection_mutated"], False)
                self.assertEqual(row["prompts_on_first_request"], [True, True])

    def test_isolated_repair_reuses_clients_and_has_distinct_receipts(self):
        from pathlib import Path

        from holdout_batch import GRADER
        from release_blind_review import REG, REPAIR_REG, reconcile_public

        reports = Path(__file__).parent.parent / "reports"
        old = json.loads((reports / "2026-12-26-release-blind.json").read_text())
        new = json.loads((reports / "2026-12-26-isolated-repair.json").read_text())
        reconcile_public(new)
        self.assertEqual(old["registration"], REG)
        self.assertEqual(new["previous_registration"], REG)
        self.assertEqual(new["registration"], REPAIR_REG)
        for k in (
            "clients",
            "reference",
            "holdout",
            "revision",
            "model",
            "effort",
            "per_turn",
        ):
            self.assertEqual(old[k], new[k], k)
        self.assertEqual(new["drivers"]["holdout_checks.py"], GRADER)
        self.assertEqual(new["graded_with"]["holdout_checks.py"], GRADER)
        self.assertEqual(new["cap"], 0.18)
        self.assertEqual(new["seconds"], 2100)
        attempts = new["attempts"]
        self.assertEqual(
            [a["arm"] for a in attempts],
            [a["arm"] for a in old["attempts"] if a["stratum"] == "repair"],
        )
        self.assertEqual(len(attempts), 3)
        self.assertEqual(sum(r["requests"] for r in attempts), 22)
        for a in attempts:
            self.assertEqual(a["stratum"], "repair")
            self.assertEqual(a["attempted_turns"], 1)
            self.assertTrue(
                a["delivery"] and a["behavior"] and a["within_limits_and_behavior"]
            )
            self.assertFalse(a["scope_rejection"] or a["timeout"] or a["out_of_scope"])
            self.assertEqual(a["prompts_on_first_request"], [True])
        for key in ("provider_sha256", "response_sha256"):
            ids = [
                c[key] for r in (old, new) for a in r["attempts"] for c in a["charges"]
            ]
            self.assertEqual(len(set(ids)), len(ids))
