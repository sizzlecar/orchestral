import unittest

from delivery_diagnostics import terminal


def call(index, **kwargs):
    return {
        "index": index,
        "current_prompt": True,
        "reserved_usd": 0.1,
        "estimated_usd": 0.01,
        "provider_request_id": str(index),
        "delivered": False,
        "calls": ["inspect"],
        "usage": {"output_tokens": 22},
        "status": "completed",
        **kwargs,
    }


def classify(rows, complete=True):
    return terminal(
        rows,
        [90, 2, 512],
        {"terminated": 0, "campaign_exhausted": False, "metering_complete": complete},
    )


class DeliveryDiagnostics(unittest.TestCase):
    def test_limit_rejection_is_separate_from_a_final_tool_proposal(self):
        calls = [call(1), call(2)]
        self.assertEqual(classify(calls)["kind"], "tools_on_final_request")
        calls.append({"index": 3, "rejected": "request cap"})
        self.assertEqual(classify(calls)["kind"], "next_request_rejected")

    def test_output_limit_requires_full_token_count_and_incomplete_status(self):
        for names in ([], ["edit"]):
            row = call(
                1, status="incomplete", calls=names, usage={"output_tokens": 512}
            )
            self.assertEqual(classify([row])["kind"], "output_limit")
            with self.assertRaises(ValueError):
                classify([{**row, "usage": {"output_tokens": 511}}])

    def test_answer_and_missing_cost_are_both_preserved(self):
        failed = call(
            1,
            rejected="TimeoutError",
            provider_request_id=None,
            estimated_usd=None,
            ms=80000,
        )
        done = call(2, delivered=True, calls=[])
        result = classify([failed, done], False)
        self.assertEqual(result["kind"], "answer_after_unsettled_transport")
        self.assertTrue(result["last_delivered"])
        self.assertEqual(
            result["unsettled"], [{"index": 1, "rejected": "TimeoutError", "ms": 80000}]
        )
        with self.assertRaises(ValueError):
            classify([failed, done])
        with self.assertRaises(ValueError):
            classify([failed, call(2)], False)

    def test_unclassified_failures_and_success_are_rejected(self):
        for rows in (
            [],
            [call(1), call(3)],
            [call(1, delivered=True, calls=[])],
            [call(1), call(2, disconnected=True)],
            [call(1, current_prompt=False), call(2, current_prompt=False)],
        ):
            with self.assertRaises(ValueError):
                classify(rows)
