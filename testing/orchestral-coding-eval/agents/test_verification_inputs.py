import json
import unittest
from collections import Counter
from pathlib import Path

import verification_inputs as choice
from exercises import HERE, sha
from meter import PRICES


class InputTest(unittest.TestCase):
    def test_proposals(self):
        path = HERE.parent / "reports/2026-12-26-verification-inputs.json"
        report = json.loads(path.read_text())
        self.assertEqual(report["driver"], sha(Path(choice.__file__)))
        self.assertEqual(report["registration"], choice.REG)
        self.assertEqual(report["arms"], choice.ARMS)
        self.assertEqual(report["prefix"], sha(Path(choice.original.__file__)))
        self.assertEqual(report["runner"], sha(Path(choice.probe.__file__)))
        self.assertEqual(
            report["order"],
            choice.probe.schedule([(c,) for c in choice.CASES], choice.ARMS),
        )
        counts = Counter()
        for order, row in zip(report["order"], report["trials"], strict=True):
            self.assertEqual(order, [row["case"], row["repetition"], row["arm"]])
            self.assertEqual(choice.label(row["actions"]), row["choice"])
            commands = [a["cmd"] for a in row["actions"]]
            proposed = []
            for cmd in commands:
                if cmd.startswith(choice.COMMAND):
                    proposed.append(cmd)
                else:
                    # Manually reviewed public commands, no shell evaluation.
                    for part in cmd.split(" && "):
                        self.assertIn(
                            part,
                            {
                                "git diff --check",
                                "cargo fmt --all -- --check",
                                "git status --short",
                                "git diff -- core/orchestral-core/src/project_instructions.rs plugins/orchestral-project-instructions-fs/src/lib.rs",
                            },
                        )
            self.assertLessEqual(len(proposed), 1)
            if proposed:
                self.assertIn(
                    proposed[0],
                    [
                        choice.COMMAND,
                        choice.COMMAND + " project_instructions",
                        choice.COMMAND + " " + choice.CLI.split("::")[-1],
                    ],
                )
                counts[row["case"], row["arm"]] += 1
            if row["case"] == "required":
                self.assertEqual(proposed, [choice.COMMAND])
            if row["case"] == "preserve":
                self.assertEqual(row["choice"], "single")
            base, cache, write, output = PRICES[report["model"]]
            expected = (
                base * (row["input"] - row["cached"] - row["write"])
                + cache * row["cached"]
                + write * row["write"]
                + output * row["output"]
            ) / 1e6
            self.assertAlmostEqual(row["usd"], expected, places=11)
        self.assertEqual(counts["implicit", "current"], 4)
        self.assertEqual(counts["implicit", "inputs"], 1)
        total = sum(row["usd"] for row in report["trials"])
        self.assertAlmostEqual(total, report["estimated_usd"], places=10)
        self.assertLessEqual(total, report["usd_cap"])
