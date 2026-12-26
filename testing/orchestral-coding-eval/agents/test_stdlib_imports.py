import statistics
import unittest
from pathlib import Path

import stdlib_imports
from exercise_receipts import read
from exercises import HERE, sha


class ImportTrialTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = HERE.parent / "reports"
        cls.trial = read(cls.root / "2026-12-26-stdlib-imports.json")

    def test_release_identity(self):
        trial = self.trial
        self.assertEqual(
            trial["archive"]["revision"], "915d8e84ebc4a086bccb921ff845e9a90cb5e4aa"
        )
        self.assertEqual(trial["driver"], sha(Path(stdlib_imports.__file__)))
        self.assertEqual(trial["files"], stdlib_imports.sources)
        self.assertEqual(
            trial["prior"],
            read(self.root / "2026-12-26-queue.json")["clients"]["orch"]["sha256"],
        )
        self.assertEqual(trial["delivery"]["previous"], trial["prior"])
        for digest in (trial["replay"]["binary"], trial["delivery"]["candidate"]):
            self.assertEqual(digest, trial["archive"]["executable_sha256"])
        self.assertEqual(len(trial["onboarding"]), 24)
        self.assertTrue(any("Git keeps user files" in s for s in trial["onboarding"]))

    def test_model_claim_tracks_independent_effect(self):
        trial = self.trial
        self.assertEqual(len(trial["replay"]["rows"]), 5)
        for role, info in trial["controls"].items():
            self.assertIs(info["reads_installed_cache"], role == "candidate")
            self.assertTrue(info["shadow"])
        delivery = trial["delivery"]
        self.assertEqual(len(delivery["rows"]), 40)
        for case in delivery["rows"]:
            self.assertEqual(case["delivered"], case["independent_exit"] == 0)
            self.assertTrue(case["matches"])
        self.assertEqual(len(delivery["upgrade"]), 4)
        for result in delivery["upgrade"]:
            self.assertEqual(result["executions"], 1)
            self.assertEqual(result["restored_with_prior"], result["interrupted"])
            self.assertEqual(result["exit"], 0)

    def test_medians_and_actual_order(self):
        trial = self.trial
        rows = trial["rows"]
        arms = ["prior", "candidate"]
        self.assertEqual(
            [(r["pair"], r["arm"]) for r in rows],
            [
                (i, arm)
                for i in range(1, 7)
                for arm in (arms if i % 2 else reversed(arms))
            ],
        )
        old, new = [
            {
                field: statistics.median(r[field] for r in rows if r["arm"] == arm)
                for field in ("suite_ms", "short_ms")
            }
            for arm in arms
        ]
        self.assertEqual(trial["median_ms"], dict(zip(arms, [old, new], strict=True)))
        self.assertEqual(
            trial["speed_gate"],
            new["suite_ms"] <= 0.8 * old["suite_ms"]
            and new["short_ms"] <= 1.1 * old["short_ms"] + 10,
        )
