import unittest

from meter import quote
from repair_costs import decompose, partition

MODEL = "gpt-6-luna"


def request(*calls):
    usage = {
        "input_tokens": 1300,
        "input_tokens_details": {"cached_tokens": 1000, "cache_write_tokens": 200},
        "output_tokens": 200,
        "output_tokens_details": {"reasoning_tokens": 120},
    }
    return {
        "reserved_usd": 1,
        "usage": usage,
        "estimated_usd": quote(MODEL, usage),
        "calls": list(calls),
    }


def attempt(success):
    call = request("bash")
    return (
        {
            "automated": success,
            "usage": {
                "usd": call["estimated_usd"],
                "observed": {
                    "requests": 1,
                    "uncached": 300,
                    "output": 200,
                    "cached": 1000,
                    "cache_write": 200,
                },
            },
        },
        [call],
    )


class RepairCosts(unittest.TestCase):
    def test_first_edit_response_counts_with_exploration_even_in_a_batch(self):
        calls = [
            request("read"),
            request("edit", "read"),
            request("edit"),
            request(),
            {"rejected": "request cap"},
        ]
        tokens, buckets = partition(calls, MODEL)
        self.assertEqual(
            tokens, {"ordinary": 400, "cache_write": 800, "cached": 4000, "output": 800}
        )
        self.assertEqual(buckets["through_first_edit_proposal"]["requests"], 2)
        self.assertEqual(buckets["after_first_edit_proposal"]["requests"], 2)

    def test_failed_attempt_included_and_reasoning_never_billed_twice(self):
        rows = [attempt(True), attempt(False)]
        result = decompose(rows, MODEL)
        self.assertEqual(result["phases"]["no_edit_proposal"]["uncached"], 600)
        self.assertEqual(
            result["usd_per_eligible_by_component"],
            {
                "ordinary": 0.00002,
                "cached": 0.00002,
                "cache_write": 0.00005,
                "output": 0.0002,
            },
        )
        self.assertIsNone(
            decompose([attempt(False)], MODEL)["usd_per_eligible_by_component"]
        )

    def test_reject_changed_usage_and_estimates(self):
        row, calls = attempt(True)
        row["usage"]["observed"]["uncached"] += 1
        with self.assertRaises(ValueError):
            decompose([(row, calls)], MODEL)
        calls[0]["estimated_usd"] = 0
        with self.assertRaises(ValueError):
            partition(calls, MODEL)
