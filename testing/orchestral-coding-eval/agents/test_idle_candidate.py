import unittest

from exercise_receipts import read
from exercises import HERE, sha
from idle_candidate_steps import TRIAL


class Candidate(unittest.TestCase):
    def test_bound_to_package_and_public_checks(self):
        package = read(TRIAL.with_name("2026-12-26-followup-package.json"))["archive"]
        evidence = read(TRIAL)
        self.assertEqual(
            evidence["plan"]["cli"]["sha256"], package["executable_sha256"]
        )
        self.assertEqual(evidence["plan"]["revision"], package["revision"])
        self.assertEqual(
            evidence["plan"]["files"]["idle_candidate.py"],
            sha(HERE / "idle_candidate.py"),
        )
        self.assertTrue(evidence["delivered"])
        self.assertEqual(len(evidence["session"]), 2)
        self.assertEqual(len(evidence["replay"]["checks"]), 19)
        self.assertTrue(all(evidence["replay"]["checks"].values()))
        self.assertFalse(evidence["usage"]["issues"])
        self.assertLess(evidence["usage"]["usd"], evidence["plan"]["cap"])
        self.assertEqual(
            evidence["usage"]["observed"]["requests"],
            sum(len(t["batches"]) for t in evidence["turns"]),
        )
        suites = [
            c for b in evidence["turns"][1]["batches"] for c in b["shell"] if c["suite"]
        ]
        self.assertEqual(suites[-1]["exit"], 0)
        self.assertEqual(suites[-1]["unittest_counts"], [8])

    def test_steps_match_meter(self):
        stages = read(TRIAL.with_name("2026-12-26-idle-candidate-steps.json"))
        self.assertEqual(stages["source"], sha(TRIAL))
        self.assertEqual(
            stages["drivers"]["idle_candidate_steps.py"],
            sha(HERE / "idle_candidate_steps.py"),
        )
        receipt = read(TRIAL)
        times = []
        elapsed = 0
        for b in receipt["turns"][1]["batches"]:
            elapsed += b["upstream_ns"]
            if b["phase"] == "with_edit":
                times.append((b["index"], elapsed))
        self.assertEqual(
            times, [(s["index"], s["upstream_ns_to_batch"]) for s in stages["steps"]]
        )
        self.assertEqual(
            stages["steps"][-1]["coverage"]["checks"], receipt["replay"]["checks"]
        )
