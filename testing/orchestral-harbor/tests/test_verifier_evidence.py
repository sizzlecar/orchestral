import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase_report import select_slots
from verifier_evidence import reference_tests, verifier_evidence


class VerifierEvidenceTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.trials = [self.root / str(n) for n in range(3)]
        for trial in self.trials:
            (trial / "verifier").mkdir(parents=True)
            self.write(trial, ["alpha", "beta"])

    def write(self, trial, names, skipped=0, log=None):
        directory = trial / "verifier"
        rows = [
            {"name": name, "status": "passed", "file_path": "test_outputs.py"}
            for name in names
        ]
        n = len(rows)
        summary = {
            "tests": n,
            "passed": n,
            "failed": 0,
            "pending": 0,
            "skipped": skipped,
            "other": 0,
        }
        (directory / "ctrf.json").write_text(
            json.dumps({"results": {"summary": summary, "tests": rows}})
        )
        (directory / "test-stdout.txt").write_text(
            log or f"collected {n} items\n=== {n} passed in 3.40s ===\n"
        )
        (directory / "reward.txt").write_text("1\n")

    def test_three_runs_must_include_exactly_same_test_identities(self):
        self.write(self.trials[2], ["beta", "alpha"])
        self.assertEqual(reference_tests(self.trials)[0]["tests"], 2)
        self.write(self.trials[2], ["beta", "gamma"])
        with self.assertRaises(ValueError):
            reference_tests(self.trials)

    def test_positive_reward_does_not_override_missing_or_skipped_tests(self):
        trial = self.trials[1]
        for names, skipped, log in [
            ([], 0, None),
            (["same", "same"], 0, None),
            (["x"], 1, None),
            (["x"], 0, "collected 1 item\n=== 0 passed in 0.5s ==="),
        ]:
            self.write(trial, names, skipped, log)
            with self.assertRaises(ValueError):
                verifier_evidence(trial)

    def test_later_reserve_cannot_override_earlier_or_original_task(self):
        candidates = [
            {"name": name, "replaces": "original"} for name in ("first", "second")
        ]
        for clean, expected in [
            ({"first", "second", "original"}, {"original": "original"}),
            ({"first", "second"}, {"original": "first"}),
            ({"second"}, {}),
        ]:
            self.assertEqual(select_slots(["original"], candidates, clean), expected)
