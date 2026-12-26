import json
import unittest
from itertools import product

from routine_panel_stats import ARMS, CASES, REPS, summary


def panel():
    return [
        {
            "case": c,
            "arm": a,
            "rep": r,
            "success": True,
            "ms": 100,
            "timeout": False,
            "requests": 3,
            "poll_only": 1,
            "usd": 0.001,
            "uncached": 60,
            "extra": "not a metric",
        }
        for c, a, r in product(CASES, ARMS, REPS)
    ]


class RoutineStats(unittest.TestCase):
    def test_regression_keeps_failure_cost_and_pairs_by_repetition(self):
        rows = panel()
        for r in rows:
            if r["arm"] == "after":
                r["ms"] = 200
                if r["case"] == "routine" and r["rep"] == 1:
                    r.update(success=False, timeout=True, ms=90001)
            elif r["arm"] == "pi" and r["case"] == "routine" and r["rep"] == 2:
                r.update(success=False)
        report = summary(rows[::-1])
        self.assertEqual(report, summary(rows))
        arm = report["all"]["arms"]["after"]
        self.assertEqual(
            (arm["attempts"], arm["successes"], arm["timeouts"]), (20, 19, 1)
        )
        self.assertEqual(
            (arm["requests"], arm["poll_only"], arm["uncached"]), (60, 20, 1200)
        )
        self.assertAlmostEqual(arm["usd_per_success"], 0.02 / 19)
        self.assertEqual(arm["pass@1"], 0.95)
        self.assertEqual(arm["pass^3"], 0.85)
        self.assertEqual(report["by_case"]["routine"]["arms"]["after"]["pass^3"], 0.4)
        self.assertEqual(report["transfer"]["arms"]["after"]["pass^3"], 1)
        self.assertEqual(report["transfer"]["comparisons"]["pi"]["bootstrap_draws"], 27)
        pairs = report["all"]["comparisons"]
        self.assertEqual(pairs["pi"]["pairs"], 18)
        self.assertEqual(pairs["before"]["pairs"], 19)
        self.assertAlmostEqual(pairs["before"]["pass^3_delta"]["estimate"], -0.15)
        for metric in ("p50", "p95"):
            stats = pairs["before"][metric]
            self.assertEqual(stats["ratio"], 2)
            self.assertEqual(stats["ci95"], [2, 2])
            self.assertFalse(stats["enough_pairs"])

    def test_resample_whole_cases_and_use_nearest_rank(self):
        rows = panel()
        for r in rows:
            if r["arm"] == "after":
                r["ms"] = 800 if r["case"] == "routine" else 100
            if r["arm"] == "opencode":
                r["ms"] = 800 if r["case"] == "syntax" else 100
        data = summary(rows)["all"]["comparisons"]
        self.assertEqual(data["pi"]["bootstrap_draws"], 256)
        self.assertEqual(data["pi"]["p50"]["ratio"], 1)
        self.assertEqual(data["pi"]["p95"]["ratio"], 8)
        self.assertEqual(data["pi"]["p50"]["ci95"], [1, 8])
        self.assertEqual(data["opencode"]["p95"]["ratio"], 1)

    def test_no_joint_success_in_some_or_all_tasks(self):
        rows = panel()
        for r in rows:
            if r["arm"] == "after" and r["case"] != "routine":
                r["success"] = False
        report = summary(rows)
        json.dumps(report, allow_nan=False)
        all_cases = report["all"]["comparisons"]["before"]
        self.assertEqual(all_cases["covered_tasks"], 1)
        self.assertEqual(all_cases["empty_draws"], 81)
        self.assertIsNone(all_cases["p50"]["ci95"])
        transfer = report["transfer"]
        self.assertIsNone(transfer["arms"]["after"]["usd_per_success"])
        self.assertIsNone(transfer["comparisons"]["before"]["p95"]["ratio"])
        self.assertEqual(transfer["comparisons"]["before"]["pairs"], 0)
        self.assertEqual(
            transfer["comparisons"]["before"]["pass@1_delta"]["ci95"], [-1, -1]
        )

    def test_reject_bad_inputs(self):
        rows = panel()
        for bad in [[], rows[1:], [*rows, rows[0]], [*rows[:-1], rows[0]]]:
            with self.assertRaises(ValueError):
                summary(bad)
        for change in (
            {"case": []},
            {"arm": "other"},
            {"rep": True},
            {"rep": 6},
            {"ms": 0},
            {"ms": 1.5},
            {"timeout": True},
            {"timeout": 0},
            {"success": 1},
            {"requests": 0},
            {"requests": 9},
            {"poll_only": 4},
            {"uncached": -1},
            {"usd": -0.5},
            {"usd": float("inf")},
            {"usd": float("nan")},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                summary([{**rows[0], **change}, *rows[1:]])
        del rows[0]["timeout"]
        with self.assertRaises(ValueError):
            summary(rows)
