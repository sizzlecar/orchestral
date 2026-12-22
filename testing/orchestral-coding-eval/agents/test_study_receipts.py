import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("use the Harbor virtualenv for the study driver")

from study_receipts import compare, ledger_check, outcome, study


class StudyReceiptsTest(unittest.TestCase):
    def test_interleaved_reservations_keep_both_charges_pending(self):
        requests = [
            {
                "id": i,
                "provider_request_id": "p" + i,
                "reserved_usd": 2,
                "estimated_usd": 1,
            }
            for i in ("x", "y")
        ]
        ledger = [
            {"id": "x", "phase": "reserve", "usd": 2},
            {"id": "y", "phase": "reserve", "usd": 2},
            {"id": "y", "phase": "settle", "usd": 1},
            {"id": "x", "phase": "settle", "usd": 1},
        ]
        self.assertEqual(ledger_check(ledger, requests, 4), 2)
        self.assertEqual(ledger_check(ledger, requests, 4, True), 2)
        with self.assertRaises(ValueError):
            ledger_check(ledger, requests, 3)
        for invalid in [
            ledger[:-1],
            ledger + ledger,
            ledger[::-1],
            ledger[:3] + ledger[2:3],
        ]:
            with self.assertRaises(ValueError):
                ledger_check(invalid, requests, 4)
        with self.assertRaises(ValueError):
            ledger_check(ledger, requests[::-1], 4)

    def test_text_cut_after_tool_proposal_is_not_a_partial_tool_call(self):
        cut = {"status": "incomplete", "calls": []}
        tool = {"calls": ["something"]}
        final = {"delivered": True}
        self.assertEqual(outcome([cut, final])["text_cut_after_proposal"], 0)
        self.assertFalse(outcome([tool, {**cut, **tool}, final])["delivered_after_cut"])
        self.assertTrue(outcome([tool, cut, final])["delivered_after_cut"])
        self.assertTrue(outcome([tool, cut, cut])["cut_again"])
        self.assertFalse(outcome([tool, cut, cut])["delivered_after_cut"])

    def test_coverage_and_cost_include_failed_attempts(self):
        rows = [
            {
                "task": task,
                "arm": arm,
                "repetition": rep,
                "turns": [],
                "ms": 1234,
                "delivered": arm == "orch" or (arm != "pi" and rep != 5),
                "usage": {"usd": 0.125, "uncached": 80},
            }
            for task, rep, arm in study.schedule()
        ]
        with self.assertRaises(ValueError):
            compare(rows[:-1])
        result = compare(rows)
        baseline = result["orch_vs"]["baseline"]
        self.assertEqual(baseline["delivery_difference"], 0.2)
        self.assertEqual(baseline["delivery_difference_95"], [0.2, 0.2])
        self.assertEqual(baseline["usd_per_delivery_ratio"], 0.8)
        timing = baseline["common_delivery_latency"]
        self.assertEqual(timing["common"], 16)
        self.assertFalse(timing["p50"]["sufficient"])
        self.assertIsNone(result["orch_vs"]["pi"]["usd_per_delivery_ratio_95"])
