import json
import unittest
from collections import Counter
from pathlib import Path

import poll_choice
import transition_choice as trial
from exercises import HERE, sha
from verification_inputs import label


class TransitionTests(unittest.TestCase):
    def test_paired_proposals_match_registration(self):
        report = json.loads(
            (HERE.parent / "reports/2026-12-26-transition-choice.json").read_text()
        )
        observed = report.pop("trials")
        usd = report.pop("estimated_usd")
        self.assertEqual(report["driver"], sha(Path(trial.__file__)))
        self.assertEqual(report["source"], sha(trial.RECEIPT))
        self.assertEqual(report["runner"], sha(Path(poll_choice.__file__)))
        self.assertEqual(
            trial.digest(json.dumps(report, indent=2, ensure_ascii=False) + "\n"),
            "8b1fcc991c97aa818552989ca8ea4e0b7cb3d2c0dc9a3bc3814be18f3bf9a151",
        )
        self.assertEqual(
            report["order"],
            poll_choice.schedule([(c,) for c in trial.CASES], trial.ARMS),
        )
        self.assertEqual(len(set(report["inputs"].values())), 6)
        self.assertAlmostEqual(usd, sum(r["usd"] for r in observed))
        self.assertLess(usd, report["usd_cap"])
        counts = Counter()
        for (case, n, arm), row in zip(report["order"], observed, strict=True):
            self.assertEqual(
                (case, n, arm), (row["case"], row["repetition"], row["arm"])
            )
            self.assertEqual(label(row["actions"]), row["choice"])
            if case == "required":
                self.assertEqual(row["actions"], [{"cmd": trial.COMMAND}])
            elif case == "boundary":
                self.assertEqual(row["choice"], "single")
            elif row["choice"] == "other":
                self.assertTrue(row["actions"])
                for action in row["actions"]:
                    self.assertRegex(action["cmd"], r"^git (status|diff)\b[^;&|\n]*$")
            else:
                self.assertIn(row["choice"], ("exact", "suite_or_filter"))
                counts[arm] += 1
        self.assertEqual(counts, {"original": 5, "compared": 3})
