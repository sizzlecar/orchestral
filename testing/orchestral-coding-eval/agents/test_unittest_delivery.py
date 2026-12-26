import unittest
from pathlib import Path

import unittest_delivery as trial
from exercise_receipts import read
from exercises import HERE, sha


class RequiredVerificationTest(unittest.TestCase):
    def test_real_python_exits_and_independent_markers(self):
        report = read(HERE.parent / "reports/2026-12-26-unittest-delivery.json")
        self.assertEqual(report["driver"], sha(Path(trial.__file__)))
        self.assertEqual(report["fixture"], sha(Path(trial.ignored_delivery.__file__)))
        self.assertEqual(
            report["upgrade_probe"], sha(Path(trial.upgrade_probe.__file__))
        )
        self.assertEqual(len(set(report["binaries"])), 2)
        self.assertEqual(len(report["rows"]), 2 * len(trial.CASES))
        self.assertEqual(
            {(r["case"], r["build"]) for r in report["rows"]},
            {(k, i) for k in trial.CASES for i in (0, 1)},
        )
        for row in report["rows"]:
            with self.subTest(case=row["case"], build=row["build"]):
                self.assertEqual(row["command_exit"], 0)
                good = row["case"] not in {"plain", "redirect", "zero", "verbose"}
                self.assertEqual(row["executed"], ["success"] if good else [])
                self.assertEqual(row["empty"], not row["delivered"])
                self.assertEqual(row["exit"] == 0, row["delivered"])
        observed = [
            (
                r["build"],
                r["case"],
                "false_accept" if r["delivered"] else "false_reject",
            )
            for r in report["rows"]
            if r["delivered"] != bool(r["executed"])
        ]
        self.assertCountEqual(
            observed,
            [(m["build"], m["case"], m["error"]) for m in report["mismatches"]],
        )
        self.assertCountEqual(
            observed,
            [
                (0, case, "false_accept")
                for case in ("zero", "plain", "verbose", "redirect")
            ]
            + [(0, "cross_runner", "false_reject"), (1, "subtests", "false_reject")],
        )

    @unittest.expectedFailure
    def test_python39_collapsed_subtests_preserve_real_execution(self):
        report = read(HERE.parent / "reports/2026-12-26-unittest-delivery.json")
        partial = next(
            r for r in report["rows"] if r["case"] == "subtests" and r["build"] == 1
        )
        self.assertEqual(partial["delivered"], bool(partial["executed"]))

    def test_recovery_contract(self):
        report = read(HERE.parent / "reports/2026-12-26-unittest-delivery.json")
        cases = report["upgrades"]
        self.assertEqual(
            {(c["interrupted"], c["verification"]) for c in cases},
            {(a, b) for a in (True, False) for b in (True, False)},
        )
        for c in cases:
            old = c["interrupted"] and c["verification"]
            self.assertEqual(c["first_exit"] != 0, old)
            self.assertEqual(c["restored_with_prior"], old)
            self.assertEqual(c["exit"], 0)
            self.assertEqual(c["executions"], 1)
