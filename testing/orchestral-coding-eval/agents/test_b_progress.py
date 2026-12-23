import json
import unittest

from b_progress import CLIENTS, aggregate


def fixture():
    local = {
        "attempts": [
            {
                "task": f"hidden-{i}",
                "client": arm,
                "repetition": n,
                "delivery": n != 5,
                "verification": {"behavior": n <= 3 or i >= 8},
            }
            for i in range(16)
            for arm in CLIENTS
            for n in range(1, 6)
        ],
        "unresolved": 0,
        "outcomes": {
            label: {
                arm: {
                    "observed": 40,
                    "delivered_and_checked": count,
                    "scope_rejected": 0,
                    "behavior": 24 if label == "repair" else 40,
                }
                for arm in CLIENTS
            }
            for label, count in (("repair", 24), ("feature", 32))
        },
    }
    term = {
        "pending_positions": 3,
        "arms": {a: {"all_tests_and_delivery": 39} for a in CLIENTS},
        "metrics": {
            "pending_rotations": 1,
            "summary": {
                a: {
                    "attempts": 39,
                    "successful": 39,
                    "maximum_with_pending": 40,
                    "mechanical_bounds": {
                        "pass@1": [39 / 40, 1],
                        "pass^3": [7.4 / 8, 1],
                        "pass@3": [1, 1],
                    },
                }
                for a in CLIENTS
            },
        },
    }
    return local, term


class TestBProgress(unittest.TestCase):
    def test_unresolved_range_preserves_problem_weights_and_secrecy(self):
        report = aggregate(*fixture())
        self.assertNotIn("hidden-", json.dumps(report))
        for x in report["combined"].values():
            self.assertEqual(
                (x["observed"], x["successful"], x["maximum_with_pending"]),
                (119, 95, 96),
            )
            self.assertAlmostEqual(x["mechanical_bounds"]["pass@1"][0], 95 / 120)
            self.assertAlmostEqual(x["mechanical_bounds"]["pass@1"][1], 96 / 120)
            self.assertAlmostEqual(
                x["mechanical_bounds"]["pass^3"][0], (0.1 + 0.4 + 7.4 / 8) / 3
            )
            self.assertEqual(x["mechanical_bounds"]["pass@3"], [1, 1])

    def test_bad_pair_and_unresolved_local_results_are_rejected(self):
        for change in (
            {"task": "hidden-1"},
            {"client": "pi"},
            {"verification": {"behavior": None}},
            {"repetition": 6},
            {"delivery": 1},
        ):
            local, term = fixture()
            local["attempts"][0].update(change)
            with self.assertRaises(ValueError):
                aggregate(local, term)

    def test_cannot_turn_withheld_rotation_into_a_point(self):
        local, term = fixture()
        term["metrics"]["summary"]["pi"]["mechanical_bounds"]["pass@1"] = [1, 1]
        with self.assertRaises(ValueError):
            aggregate(local, term)
        local, term = fixture()
        term["pending_positions"] = 1
        with self.assertRaises(ValueError):
            aggregate(local, term)

    def test_only_same_problem_same_rotation_counts_as_both_peers_passing(self):
        local, term = fixture()
        local["attempts"][0]["delivery"] = False
        local["attempts"][3]["verification"]["behavior"] = True
        local["outcomes"]["repair"]["orch"]["behavior"] = 25
        report = aggregate(local, term)["repair"]
        self.assertEqual(
            report["orch"]["failed_with_both_peers_passing"], {"delivery": 1}
        )
        self.assertEqual(report["pi"]["failed_with_both_peers_passing"], {})
        self.assertEqual(report["orch"]["tasks_by_success_count"]["3"], 8)

    def test_scope_failure_stays_distinct_from_failed_tests(self):
        local, term = fixture()
        local["attempts"][3]["verification"]["violation"] = "private"
        with self.assertRaises(ValueError):
            aggregate(local, term)
        local["outcomes"]["repair"]["orch"]["scope_rejected"] = 1
        summary = aggregate(local, term)
        self.assertNotIn("private", json.dumps(summary))
        self.assertEqual(summary["repair"]["orch"]["failures"]["scope"], 1)
