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
