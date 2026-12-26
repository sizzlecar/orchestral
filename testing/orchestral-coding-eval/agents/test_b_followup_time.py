"""Public checks for the anonymous historical follow-up timing report."""

import unittest
from collections import Counter, defaultdict
from pathlib import Path

import b_followup_time as t


def call(index, tools):
    return {
        "index": index,
        "id": f"local-{index}",
        "provider_request_id": f"upstream-{index}",
        "response_id": f"response-{index}",
        "turn": 2,
        "http_status": 200,
        "status": "completed",
        "requested_model": t.MODEL,
        "model": t.MODEL,
        "reserved_usd": 0.01,
        "estimated_usd": 0.001,
        "ms": 25,
        "tool_bytes": 2 if not tools else 100,
        "calls": tools,
        "delivered": True,
        "usage": {
            "input_tokens": 100,
            "input_tokens_details": {"cached_tokens": 80},
            "output_tokens": 45,
            "output_tokens_details": {"reasoning_tokens": 20},
        },
    }


class FollowupTests(unittest.TestCase):
    def test_unique_across_attempts_and_missing_starts(self):
        rows = [call(1, ["bash"]), call(2, [])]
        seen = set()
        t.validate_calls(rows, rows, 2, seen)
        with self.assertRaises(AssertionError):
            t.validate_calls(rows, rows[1:], 2, set())
        for k in ("id", "provider_request_id", "response_id"):
            another = [dict(call(3, []), index=1)]
            another[0][k] = rows[0][k]
            with self.assertRaises(ValueError):
                t.validate_calls(another, another, 2, seen.copy())

    def test_mixed_batches_and_overlapping_relay_are_not_overcounted(self):
        rows = [
            call(1, ["file_read", "text_search"]),
            call(2, ["bash", "edit"]),
            call(3, []),
            call(4, ["write_stdin", "write_stdin"]),
            call(5, []),
        ]
        data = defaultdict(Counter)
        self.assertEqual(t.measure(rows, 120, data), (120, 125, -5))
        self.assertEqual(data["mixed"]["requests"], 1)
        self.assertEqual(data["read_search"]["proposals"], 2)
        self.assertEqual(data["stdin"]["requests"], 1)
        self.assertEqual(data["intermediate_no_tools"]["requests"], 1)
        self.assertEqual(data["final"]["requests"], 1)
        self.assertEqual(data["all"]["requests"], 5)
        self.assertEqual(data["all"]["output"], 225)
        self.assertEqual(data["all"]["reasoning"], 100)
        self.assertEqual(data["all"]["uncached"], 100)
        with self.assertRaises(AssertionError):
            t.measure(rows[:-1], 120, data)

    def test_public_reconciliation(self):
        result = t.base.read(t.base.REPORTS / "2026-12-26-b-followup-time.json")
        self.assertEqual(result["driver"], t.sha(Path(t.__file__)))
        previous = t.base.checked(t.DEADLINES, result["deadlines"])
        reference = previous["feature_common_success_ms"]["pi"]
        second = result["second_turn"]
        self.assertEqual(second["tasks"], reference["tasks"])
        self.assertEqual(second["pairs"], reference["common"])
        self.assertEqual(second["same_meter_sensitivity"]["pairs"], 36)
        self.assertEqual(sum(result["meter_pairs"].values()), 37)
        self.assertIsNone(second["exclusive_non_upstream_ms"])
        self.assertIsNone(second["exclusive_upstream_ms"])
        timing = second["timing"]
        for i, arm in enumerate(t.ARMS):
            data = second["requests"][arm]
            self.assertEqual(data["final"]["requests"], second["pairs"])
            for metric, value in data["all"].items():
                self.assertEqual(sum(data[k][metric] for k in t.CATEGORIES), value)
            self.assertEqual(data["all"]["relay_ms"], timing["relay_ms"]["totals"][i])
            self.assertEqual(
                timing["wall_ms"]["p50"][i], reference[arm]["followup"]["p50_ms"]
            )
            self.assertEqual(
                timing["wall_ms"]["totals"][i],
                timing["signed_remainder_ms"]["totals"][i]
                + timing["relay_ms"]["totals"][i],
            )
        self.assertAlmostEqual(
            timing["wall_ms"]["paired_mean_delta"],
            timing["relay_ms"]["paired_mean_delta"]
            + timing["signed_remainder_ms"]["paired_mean_delta"],
        )
