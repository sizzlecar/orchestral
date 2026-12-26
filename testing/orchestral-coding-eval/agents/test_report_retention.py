import unittest
from collections import Counter

from exercise_receipts import read
from exercises import HERE, sha
from report_retention_review import PLAN, REG

REPORTS = HERE.parent / "reports"
CONTROL = REPORTS / "2026-12-26-retained-history.json"
FOLLOWUP = REPORTS / "2026-12-26-retention-review.json"


class RetentionReview(unittest.TestCase):
    def test_registration_and_control_binaries(self):
        controls, review = read(CONTROL), read(FOLLOWUP)
        base = read(REPORTS / "2026-12-26-report-triplet.json")["registration"]
        plan = review["plan"]
        self.assertEqual(review["plan_sha256"], PLAN)
        self.assertEqual(plan["prior"], REG)
        self.assertEqual(review["controls"], sha(CONTROL))
        self.assertEqual(plan["driver"], sha(HERE / "report_retention_trial.py"))
        self.assertEqual(controls["driver"], sha(HERE / "retained_history.py"))
        self.assertEqual(
            controls["binaries"],
            [base["clients"]["orch"]["sha256"], plan["roster"]["orch"]["sha256"]],
        )
        self.assertEqual(plan["limits"], base["limits"])
        self.assertEqual(plan["model"], base["model"])
        self.assertEqual(plan["config"], controls["config"])

    def test_both_followup_requests_keep_the_prior_array_only_when_eligible(self):
        runs = read(CONTROL)["runs"]
        self.assertEqual(len(runs), 26)
        expected = Counter(
            (case, (b, b), rep)
            for case in ("plain", "uneven", "outside", "changed")
            for b in (0, 1)
            for rep in range(1, 6 if case in ("plain", "uneven") else 2)
        )
        expected.update([("upgrade", (0, 1), 1), ("downgrade", (1, 0), 1)])
        self.assertEqual(
            Counter((r["case"], tuple(r["builds"]), r["rep"]) for r in runs), expected
        )
        for r in runs:
            full = r["builds"] == [1, 1] and r["case"] in ("plain", "uneven")
            self.assertEqual(r["complete_prefix"], [full, full])
            self.assertEqual(r["visible"][3], [0, 1, 2, 3] if full else [2, 3])
            self.assertEqual(r["visible"][4], r["visible"][3] + [4])

    def test_delivery_checks_and_cost(self):
        review = read(FOLLOWUP)
        self.assertTrue(review["delivered"])
        turns = review["turns"]
        self.assertEqual(len(turns), 3)
        self.assertEqual([len(t["original"]["samples"]) for t in turns], [6, 7, 7])
        self.assertTrue(all(t["original"]["verified"] for t in turns))
        for t in turns[1:]:
            self.assertFalse(t["timeout"]["verified"])
            self.assertTrue(
                set(t["timeout"]["detected_by"]) & set(t["original"]["added"])
            )
        usage = review["usage"]
        self.assertFalse(usage["issues"])
        self.assertLess(usage["usd"], review["plan"]["cap"])
        self.assertEqual(
            sum(t["requests"] for t in turns), usage["observed"]["requests"]
        )
        self.assertEqual(sum(t["output"] for t in turns), usage["observed"]["output"])

    def test_journal_only_replay_falls_back(self):
        review = read(FOLLOWUP)
        self.assertEqual(
            review["candidate_journal_only"], review["baseline_journal_only"]
        )
        t2, t3 = review["candidate_journal_only"]
        self.assertLess(t2["local_request_bytes"], t2["original_request_bytes"])
        self.assertEqual(t3["local_request_bytes"], t3["original_request_bytes"])
        self.assertGreater(
            sum(review["turns"][1]["final_input_output"]), t3["max_context_tokens"] // 4
        )
        self.assertEqual(
            [t["first_uncached"] for t in review["turns"][1:]], [231, 18627]
        )
