import json
import unittest
from pathlib import Path

import sampling_choice as choice
import sampling_review as review
from exercise_receipts import read
from exercises import HERE, sha


class SamplingTest(unittest.TestCase):
    def test_no_credit_for_missing_benchmarks_or_restricted_command_changes(self):
        order = choice.probe.schedule(
            [("D11",), ("D12",), ("fixed",)], ["base", "pilot"]
        )
        rows = [
            {
                "case": name,
                "repetition": rep,
                "arm": arm,
                "classification": "exact"
                if name == "fixed"
                else "single"
                if arm == "pilot"
                else "other",
            }
            for name, rep, arm in order
        ]
        self.assertTrue(review.verdict(rows)[1])
        control = next(r for r in rows if r["case"] == "fixed" and r["arm"] == "pilot")
        control["classification"] = "single"
        self.assertFalse(review.verdict(rows)[1])
        control["classification"] = "exact"
        for r in rows:
            if r["case"] == "D11" and r["repetition"] <= 2:
                r["classification"] = "no_shell"
        self.assertFalse(review.verdict(rows)[1])
        with self.assertRaises(AssertionError):
            review.verdict(rows[:-1])

    def test_reduces_reply_to_proposed_tools_and_distinguishes_extra_actions(self):
        item = {
            "type": "function_call",
            "name": "exec_command",
            "arguments": json.dumps({"cmd": choice.EXACT}),
        }
        out = {
            "status": "completed",
            "output": [{"type": "reasoning", "content": "ignored"}, item],
        }
        proposal = choice.proposed(out)
        self.assertNotIn("ignored", json.dumps(proposal))
        self.assertEqual(choice.label(proposal), "exact")
        out["output"].append(item)
        self.assertEqual(choice.label(choice.proposed(out)), "shell")
        out["output"] = [
            {**item, "arguments": json.dumps({"cmd": choice.EXACT, "session": {}})}
        ]
        self.assertEqual(choice.label(choice.proposed(out)), "shell")
        out["status"] = "incomplete"
        self.assertEqual(choice.label(choice.proposed(out)), "incomplete")

    def test_real_review_and_durations(self):
        report = read(HERE.parent / "reports/2026-12-26-sampling-review.json")
        self.assertEqual(report["driver"], sha(Path(choice.__file__)))
        self.assertEqual(report["reviewer"], sha(Path(review.__file__)))
        self.assertEqual(report["source"], sha(choice.SOURCE))
        self.assertEqual(report["plan"], review.PLAN)
        self.assertEqual(
            review.verdict(report["trials"]), (report["summary"], report["accepted"])
        )
        self.assertAlmostEqual(
            sum(r["usd"] for r in report["trials"]), report["estimated_usd"]
        )
        self.assertLess(report["estimated_usd"], report["usd_cap"])
        self.assertEqual(
            [
                (r["name"], r["executions"], r["original_ms"], r["is_lower_bound"])
                for r in report["recorded"]
            ],
            [("D11", 300, 26460, True), ("D12", 25, 5138, False)],
        )
        for r in report["recorded"]:
            self.assertLessEqual(r["original_ms"], r["gap_ms"])
