import json
import unittest
from collections import Counter
from pathlib import Path

import fallback_checks as history
import next_check_sources as experiment
from exercise_receipts import read
from exercises import HERE, sha
from meter import digest
from verification_inputs import label

REPORTS = HERE.parent / "reports"


class CheckSources(unittest.TestCase):
    def test_actual_execution_after_pass(self):
        observed = read(REPORTS / "2026-12-26-fallback-checks.json")
        self.assertEqual(observed["driver"], sha(Path(history.__file__)))
        rows = observed["rows"].values()
        self.assertEqual(
            Counter(r["arm"] for r in rows), {"orch": 15, "opencode": 12, "pi": 12}
        )
        cli = []
        for r in rows:
            self.assertEqual(r["status"], "passed")
            self.assertEqual(
                sum(
                    c["exit"] == 0 and c["target"] == "discovery" and c["five_pass"]
                    for c in r["launches"]
                ),
                1,
            )
            for cmd in r["launches"]:
                self.assertEqual(
                    cmd["prior"],
                    sorted(k for k, v in r["first_seen"].items() if v < cmd["step"]),
                )
                if cmd["target"] == "cli":
                    cli.append(cmd)
                    self.assertEqual(r["arm"], "orch")
                    self.assertEqual(cmd["exit"], 101)
                    self.assertTrue(cmd["suite_failure"])
                    self.assertIn("five_pass", cmd["prior"])
                    self.assertIn("example", cmd["prior"])
        self.assertCountEqual(
            [c["build"] for c in cli], [["1m 09s"], ["1m 10s"], ["1m 10s"]]
        )
        self.assertEqual(sum("function" in c["prior"] for c in cli), 1)
        self.assertEqual(sum("example" in r["first_seen"] for r in rows), 5)

    def test_paired_control_digest_and_decisions(self):
        data = read(REPORTS / "2026-12-26-next-check-sources.json")
        trials = data.pop("trials")
        total = data.pop("estimated_usd")
        self.assertEqual(
            digest(json.dumps(data, indent=2, ensure_ascii=False) + "\n"),
            "39e0b5c7668466983016c47ca8aa9e12f648b31894ce15864901eced2bd974f3",
        )
        for name, mod in [
            ("driver", experiment),
            ("prefix", experiment.prefix),
            ("runner", experiment.probe),
        ]:
            self.assertEqual(data[name], sha(Path(mod.__file__)))
        self.assertEqual(data["reference"], sha(experiment.REFERENCE))
        self.assertEqual(
            data["inputs"]["original"],
            read(experiment.REFERENCE)["inputs"]["implicit-original"],
        )
        self.assertEqual(data["order"], experiment.order())
        self.assertAlmostEqual(total, sum(t["usd"] for t in trials))
        self.assertLess(total, data["usd_cap"])
        builds = Counter()
        for expected, t in zip(data["order"], trials, strict=True):
            self.assertEqual([t["case"], t["repetition"], t["arm"]], expected)
            self.assertEqual(label(t["actions"]), t["choice"])
            for action in t["actions"]:
                cmd = action["cmd"]
                if cmd.startswith(history.COMMAND):
                    builds[t["arm"]] += 1
                else:
                    for part in cmd.split(" && "):
                        self.assertRegex(
                            part, r"^(git (status|diff)|cargo fmt)\b[^;&|`$\n]*$"
                        )
        self.assertEqual(builds, {"original": 2, "reversed": 5, "no_example": 3})
