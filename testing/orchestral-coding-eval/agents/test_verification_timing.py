import subprocess
import tempfile
import unittest
from pathlib import Path

import verification_timing as timing
from exercises import HERE, save, sha

REPORTS = HERE.parent / "reports"


class TimingTest(unittest.TestCase):
    def test_history_is_complete_and_failures_are_separate(self):
        data = timing.read(REPORTS / "2026-12-26-verification-timing.json")
        index = timing.read(timing.INDEX)
        self.assertEqual(data["index"], sha(timing.INDEX))
        self.assertEqual(data["driver"], sha(Path(timing.__file__)))
        known = {r["manifest"]: r for r in index["rows"] if "gap" not in r}
        self.assertEqual(len(data["rows"]), len(known))
        self.assertEqual(data["excluded"], 4)
        for row in data["rows"]:
            item = known.pop(row["manifest"])
            self.assertEqual(row["status"], item["status"])
            self.assertEqual(row["arm"], item["arm"])
            self.assertEqual(row["prior_pass_counts"] is None, item["cli"] is None)
        self.assertFalse(known)
        for arm, groups in data["summary"].items():
            for label, actual in groups.items():
                rows = [
                    r
                    for r in data["rows"]
                    if r["arm"] == arm
                    and (r["prior_pass_counts"] is None) == (label == "other")
                ]
                self.assertEqual(actual, timing.describe(rows))
        self.assertEqual(data["summary"]["orch"]["cli"]["passed_median_ms"], 124961)

    def test_reconstruct_integrated_pair_drivers(self):
        data = timing.read(REPORTS / "2026-12-26-integrated-pair.json")
        plan = data["plan"]
        package = REPORTS / "2026-12-26-integrated-package.json"
        self.assertEqual(sha(package), plan["package"])
        self.assertEqual(
            timing.read(package)["package"]["executable_sha256"],
            plan["configs"]["orch"]["client"]["sha256"],
        )
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            for name, source in (
                ("launch", "verification_trial"),
                ("review", "verification_trial_review"),
            ):
                (base / f"{name}.py").write_bytes((HERE / f"{source}.py").read_bytes())
            subprocess.run(
                ["git", "apply", HERE.parent / "development/integrated-pair.patch"],
                cwd=tmp,
                check=True,
            )
            self.assertEqual(sha(base / "launch.py"), plan["driver"])
            self.assertEqual(sha(base / "review.py"), data["reviewer"])
            self.assertIn(data["registration"], (base / "review.py").read_text())
            save(base / "plan.json", plan)
            self.assertEqual(sha(base / "plan.json"), data["registration"])
        self.assertEqual(data["exit"], 0)
        self.assertEqual(len(data["rows"]), 2)
        self.assertAlmostEqual(
            sum(r["usage"]["usd"] for r in data["rows"]), data["estimated_usd"]
        )
        self.assertLess(data["estimated_usd"], plan["budget_usd"])
        self.assertEqual(
            sum(t["requests"] for r in data["rows"] for t in r["turns"]),
            data["requests"],
        )
        for n, row in enumerate(data["rows"], 1):
            self.assertEqual(len(row["turns"]), n)
            self.assertTrue(row["eligible_for_review"])
            self.assertFalse(row["inspection_mutation"])
            self.assertEqual(row["controls"]["reference"], row["checks"])
            self.assertEqual(
                sum(x.endswith("FAILED") for x in row["controls"]["regression"]), n
            )
            self.assertEqual(row["ms"], sum(t["ms"] for t in row["turns"]))
        first, second = data["rows"]
        self.assertEqual(
            [
                c["bind_denials"]
                for c in first["timeline"]["commands"]
                if c["bind_denials"]
            ],
            [44],
        )
        self.assertEqual(second["turns"][0]["session"], second["turns"][1]["session"])
        tests = [c["start"] for c in second["timeline"]["commands"] if c["reports"]]
        self.assertLess(tests[0], second["timeline"]["edit"])
        self.assertGreater(tests[1], second["timeline"]["edit"])
