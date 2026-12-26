import unittest
from pathlib import Path

import verification_surface
import verification_trial
import verification_trial_review as review
from exercise_receipts import read
from exercises import HERE, sha

REPORTS = HERE.parent / "reports"


class TrialTest(unittest.TestCase):
    def test_two_executables_same_tool_surface(self):
        data = read(REPORTS / "2026-12-26-verification-surface.json")
        base = read(REPORTS / "2026-12-26-release-resume.json")
        trial = read(REPORTS / "2026-12-26-verification-trial.json")
        self.assertEqual(
            data["executables"],
            [a["plan"]["configs"]["orch"]["client"]["sha256"] for a in (base, trial)],
        )
        self.assertEqual(data["driver"], sha(Path(verification_surface.__file__)))
        self.assertEqual(len(data["rows"]), 4)
        for row in data["rows"]:
            self.assertEqual(
                row["systems"]["current"] == row["systems"]["inputs"],
                row["path"] == "notes.txt",
            )

    def test_native_followup(self):
        data = read(REPORTS / "2026-12-26-verification-trial.json")
        self.assertEqual(data["registration"], review.TRIAL)
        self.assertEqual(data["reviewer"], sha(Path(review.__file__)))
        self.assertEqual(data["plan"]["driver"], sha(Path(verification_trial.__file__)))
        self.assertEqual(data["plan"]["patch"], sha(verification_trial.PATCH))
        self.assertEqual(data["exit"], 0)
        self.assertEqual(data["requests"], 16)
        self.assertEqual([r["task"] for r in data["rows"]], data["plan"]["tasks"])
        self.assertAlmostEqual(
            sum(r["usage"]["usd"] for r in data["rows"]), data["estimated_usd"]
        )
        self.assertLess(data["estimated_usd"], data["plan"]["budget_usd"])
        for n, row in enumerate(data["rows"], 1):
            self.assertTrue(row["eligible_for_review"])
            self.assertFalse(row["inspection_mutation"])
            self.assertEqual(len(row["turns"]), n)
            self.assertEqual(row["controls"]["reference"], row["checks"])
            self.assertEqual(
                sum(x.endswith("FAILED") for x in row["controls"]["regression"]), n
            )
            self.assertEqual(row["ms"], sum(t["ms"] for t in row["turns"]))
            for i, turn in enumerate(row["turns"], 1):
                self.assertLess(turn["ms"], 165000)
                self.assertEqual(len(turn["prompts"]), i)
                self.assertEqual(turn["full_prompt_history"], [True] * turn["requests"])
        first, second = data["rows"]
        self.assertGreater(first["timeline"]["target"], first["timeline"]["edit"])
        self.assertEqual(second["turns"][0]["session"], second["turns"][1]["session"])
        cmd = second["turns"][-1]["commands"][0]
        self.assertEqual(cmd["exit"], 0)
        self.assertIn("&& cargo test -p orchestral-cli", cmd["command"])
        self.assertTrue(
            any("1 passed;" in s and "57 filtered out;" in s for s in cmd["reports"])
        )
