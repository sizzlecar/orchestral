import random
import unittest
from collections import Counter
from copy import deepcopy

from paired_diagnostics import Task, analyze, groups, repair, samples


def matrix(tasks):
    return {
        arm: {
            (t.name, i): {
                "automated": True,
                "timeout": False,
                "ms": i * 100,
                "fraction": i * 0.2,
                "usage": {"usd": 1, "uncached": 20, "issues": []},
            }
            for t in tasks
            for i in range(1, 6)
        }
        for arm in ("orch", "pi", "opencode")
    }


class PairedDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        self.tasks = [
            Task("a", "repair", "a", "one", "mac"),
            Task("b", "terminal", "b", "two", "spark"),
        ]
        self.arms = matrix(self.tasks)

    def test_failures_remain_in_the_bill_but_not_in_common_latency(self):
        failure = self.arms["orch"]["a", 1]
        failure.update(automated=False, timeout=True, ms=20000, fraction=1.01)
        failure["usage"]["usd"] = 10
        self.arms["pi"]["a", 2]["ms"] = 2
        result = analyze(self.tasks, self.arms, draws=20)
        c = result["comparisons"]["pi"]
        self.assertEqual(c["metrics"]["usd"]["point"], 19 / 9)
        self.assertEqual(c["metrics"]["uncached"]["point"], 10 / 9)
        self.assertAlmostEqual(c["metrics"]["pass@1"]["point"], -0.1)
        self.assertAlmostEqual(c["metrics"]["pass^3"]["point"], -0.3)
        self.assertEqual(c["metrics"]["pass@3"]["point"], 0)
        self.assertEqual(c["latency"]["mac"]["common"], 4)
        self.assertEqual(c["latency"]["spark"]["common"], 5)
        self.assertEqual(c["latency"]["mac"]["p95"]["orch_ms"], 500)
        self.assertFalse(c["latency"]["mac"]["p50"]["sufficient"])
        self.assertTrue(c["metrics"]["pass@1"]["degenerate"])
        self.assertEqual(c["excluding_repository"]["one"]["pass@1"], 0)
        self.assertEqual(result["arms"]["orch"]["distribution"], [0, 0, 0, 0, 1, 1])

    def test_tied_panel_and_zero_success_do_not_establish_ratios(self):
        for arm in self.arms.values():
            for row in arm.values():
                row["automated"] = False
        result = analyze(self.tasks, self.arms, draws=15)
        for peer in result["comparisons"].values():
            self.assertEqual(peer["ties"], 2)
            self.assertTrue(peer["metrics"]["pass@1"]["degenerate"])
            for k in ("usd", "uncached", "mac/p50", "spark/p95"):
                m = peer["metrics"][k]
                self.assertIsNone(m["point"])
                self.assertIsNone(m["interval_95"])
                self.assertEqual(m["undefined_draws"], 15)

    def test_incomplete_draws_are_not_dropped(self):
        self.tasks[1] = Task("b", "repair", "b", "two", "mac")
        for i in range(1, 6):
            self.arms["orch"]["a", i]["automated"] = False
        result = analyze(self.tasks, self.arms, draws=120)
        c = result["comparisons"]["pi"]
        self.assertEqual(c["metrics"]["usd"]["point"], 2)
        self.assertGreater(c["metrics"]["usd"]["undefined_draws"], 0)
        self.assertIsNone(c["metrics"]["usd"]["interval_95"])
        self.assertEqual(c["metrics"]["pass@1"]["interval_95"], [-1, 0])
        self.assertEqual(c, result["comparisons"]["opencode"])

    def test_variants_cluster_and_each_stratum_is_represented(self):
        other = Task("variant", "repair", "a", "one", "mac")
        cases = self.tasks + [other, Task("c", "repair", "c", "three", "mac")]
        rng = random.Random(123)
        for _ in range(30):
            draw = Counter(t.name for t in samples(groups(cases), rng))
            self.assertEqual(draw["a"], draw["variant"])
            self.assertEqual(draw["a"] + draw["c"], 2)
            self.assertEqual(draw["b"], 1)
        with self.assertRaises(ValueError):
            groups(self.tasks + [Task("x", "terminal", "a", "one", "spark")])

    def test_missing_usage_repetition_or_verdict_rejected(self):
        for change in (
            {"usage": {"issues": [], "uncached": None, "usd": 0}},
            {"automated": None},
            {"ms": 0},
            {"fraction": 1.2},
        ):
            bad = deepcopy(self.arms)
            bad["pi"]["a", 2].update(change)
            with self.assertRaises(ValueError):
                analyze(self.tasks, bad, draws=2)
        del self.arms["pi"]["a", 5]
        with self.assertRaises(ValueError):
            analyze(self.tasks, self.arms, draws=2)

    def test_repair_report_must_match_verified_observations(self):
        receipt = {
            "mechanical": {
                "measurement_complete": True,
                "attempts": {
                    arm: [
                        dict(row, task=name, repetition=i)
                        for (name, i), row in attempts.items()
                    ]
                    for arm, attempts in self.arms.items()
                },
            },
            "observations": [
                {
                    "task": "a",
                    "repetition": 1,
                    "arm": "pi",
                    "eligible_for_review": False,
                }
            ],
        }
        with self.assertRaisesRegex(ValueError, "disagreement"):
            repair(receipt)
