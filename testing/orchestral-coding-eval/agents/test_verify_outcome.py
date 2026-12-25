import unittest

from verify_outcome import differences, timing, usage


class OutcomeTest(unittest.TestCase):
    def test_paired_draw_keeps_repetitions_and_opponents_together(self):
        table = {
            "a": {
                "orch": {"direct": 5, "eligible": 5},
                "pi": {"direct": 3, "eligible": 5},
            },
            "b": {
                "orch": {"direct": 1, "eligible": 4},
                "pi": {"direct": 2, "eligible": 4},
            },
        }
        delta = differences(list(table), table, "pi", {"seed": 17, "draws": 1000})
        self.assertEqual(delta, {"eligible": [0, 0, 0], "direct": [10, -20, 40]})

    def test_excludes_cross_window_pairs_and_unverified_delivery(self):
        rows = {}
        for i in range(1, 5):
            for a in ("orch", "baseline"):
                rows["a", i, a] = {
                    "eligible": int(i != 3 or a == "orch"),
                    "window": "original"
                    if i < 2 or (i == 2 and a == "orch")
                    else "supplement",
                    "ms": 100 * i + int(a == "orch"),
                }
        for p, ms in (("original", 100), ("supplement", 400)):
            self.assertEqual(
                timing(rows, "baseline", p),
                {"pairs": 1, "tasks": 1, "p50_ms_orch_peer": [ms + 1, ms]},
            )

    def test_charges_include_failure_and_unknown_unit_cost_for_zero_successes(self):
        failure = {"eligible": 0, "usage": {"observed": {"requests": 3}, "usd": 0.2}}
        self.assertIsNone(usage([failure])["usd_per_eligible"])
        self.assertEqual(
            usage([failure, {**failure, "eligible": 1}]),
            {"requests": 6, "estimated_usd": 0.4, "usd_per_eligible": 0.4},
        )
