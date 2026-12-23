import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import terminal_review as review


def sample(arm):
    return {
        "order": ["fixture", 1, arm],
        "verification": True,
        "delivery": True,
        "receipt": "result",
        "exception": None,
    }


class CombinedTests(unittest.TestCase):
    @staticmethod
    def panel():
        rows = []
        for n in range(1, 6):
            for arm in ("orch", "pi", "opencode"):
                item = sample(arm)
                item["order"][1] = n
                item.update(
                    requests=1,
                    elapsed_ms=1000 * n,
                    estimated_usd=0.25,
                    usage={
                        "issues": [],
                        "uncached": 50,
                        "usd": 0.25,
                        "observed": {
                            "requests": 1,
                            "uncached": 50,
                            "reasoning": None if n == 2 else 10,
                        },
                    },
                )
                rows.append((item, "tests"))
        return rows

    def test_pending_rotation_bounds_preserve_denominator_and_exclude_cost(self):
        rows = self.panel()
        rows[-1] = (rows[-1][0], "unresolved")
        rows[0][0].update(
            delivery=False, elapsed_ms=None, exception="AgentTimeoutError"
        )
        result = review.terminal_metrics(rows, {"fixture": 10})
        self.assertNotIn("fixture", str(result))
        self.assertEqual(result["pending_rotations"], 1)
        a = result["summary"]["orch"]
        self.assertEqual(a["attempts"], 4)
        self.assertEqual(a["maximum_with_pending"], 4)
        self.assertEqual(a["mechanical_bounds"]["pass@1"], [0.6, 0.8])
        self.assertEqual(a["mechanical_bounds"]["pass^3"], [0.1, 0.4])
        self.assertEqual(a["delivered_and_verified_by_fraction"]["0.25"], 1)
        self.assertEqual(a["per_success_usd"], 1 / 3)
        self.assertIsNone(a["meter"]["reasoning"])
        self.assertEqual(result["latency"]["pi"]["common"], 3)
        self.assertEqual(result["latency"]["pi"]["p50"]["orch_ms"], 3000)
        self.assertFalse(result["latency"]["pi"]["p50"]["sufficient"])
        self.assertEqual(
            result["summary"]["pi"]["mechanical_bounds"]["pass^3"], [0.4, 1.0]
        )

    def test_missing_and_malformed_evidence_cannot_be_treated_as_pending(self):
        for rows in (self.panel()[:-3], self.panel() + self.panel()[:3]):
            with self.assertRaises(ValueError):
                review.terminal_metrics(rows, {"fixture": 10})
        for change in ({"elapsed_ms": None}, {"requests": 3}, {"estimated_usd": 0}):
            rows = self.panel()
            rows[0][0].update(change)
            with self.assertRaises(ValueError):
                review.terminal_metrics(rows, {"fixture": 10})

    def test_no_success_means_no_cost_or_latency_ratio(self):
        rows = self.panel()
        for attempt, _ in rows:
            attempt["verification"] = False
        result = review.terminal_metrics(rows, {"fixture": 10})
        self.assertIsNone(result["summary"]["orch"]["per_success_usd"])
        self.assertIsNone(result["latency"]["pi"]["p50"]["ratio"])

    def test_unknown_verifier_withholds_both_peers_but_timeout_counts(self):
        arms = ["orch", "pi", "opencode"]
        rotation = [(sample(k), "tests") for k in arms]
        rotation[1] = (
            dict(
                sample("pi"),
                delivery=False,
                verification=False,
                exception="AgentTimeoutError",
            ),
            "timeout",
        )
        result = review.paired_totals(rotation)
        self.assertEqual(result["pending_positions"], 0)
        self.assertEqual(result["arms"]["pi"]["attempts"], 1)
        self.assertEqual(result["arms"]["pi"]["all_tests_and_delivery"], 0)
        self.assertEqual(result["arms"]["pi"]["timeout"], 1)
        rotation[1] = (rotation[1][0], "unresolved")
        self.assertEqual(
            review.paired_totals(rotation), {"pending_positions": 3, "arms": {}}
        )
        with self.assertRaises(ValueError):
            review.paired_totals(rotation[:2])
        with self.assertRaises(ValueError):
            review.paired_totals([rotation[0]] * 3)

    def test_complete_report_must_match_original_log(self):
        shared = {
            "receipt": "result",
            "lock": "lock",
            "exception": None,
            "reward": {"reward": 1.0},
        }
        local = dict(shared, tests={"ctrf": "full", "stdout": "log"})
        proof = dict(shared, classification="tests", ctrf="full", log="log")
        self.assertEqual(review.position_proof(local, sample("orch"), proof), "tests")
        for key in [
            "receipt",
            "lock",
            "exception",
            "reward",
            "ctrf",
            "log",
            "classification",
        ]:
            with self.assertRaises(ValueError):
                review.position_proof(local, sample("orch"), {**proof, key: "changed"})

    def test_zero_reward_without_test_metadata_still_requires_report(self):
        shared = {
            "receipt": "result",
            "lock": "lock",
            "exception": None,
            "reward": {"reward": 0.0},
        }
        local = dict(shared, tests=None)
        proof = dict(shared, classification="tests", ctrf="failed", log="log")
        attempt = dict(sample("orch"), verification=False)
        self.assertEqual(review.position_proof(local, attempt, proof), "tests")
        with self.assertRaises(ValueError):
            review.position_proof(local, attempt, dict(proof, ctrf=None))
        self.assertEqual(
            review.position_proof(
                local, attempt, dict(proof, classification="review", ctrf=None)
            ),
            "unresolved",
        )

    def test_duplicate_billing_across_campaigns_is_invalid(self):
        one = {"id": "1", "response_id": "a", "provider_request_id": "p"}
        two = {"id": "2", "response_id": "b", "provider_request_id": "q"}
        with patch.object(Path, "glob", return_value=[Path("charge")]):
            with patch.object(review.parallel, "requests", side_effect=[[one], [two]]):
                review.check_identities([Path("a"), Path("b")], 2)
            for k, value in one.items():
                with (
                    patch.object(
                        review.parallel,
                        "requests",
                        side_effect=[[one], [{**two, k: value}]],
                    ),
                    self.assertRaises(ValueError),
                ):
                    review.check_identities([Path("a"), Path("b")], 2)
