import unittest
from pathlib import Path

import expected_failures
import fixture_counts
import nonpassing_package
import notice_probe
from exercise_receipts import read
from exercises import HERE, sha

REPORTS = HERE.parent / "reports"


class ExpectedFailureTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.previous = read(REPORTS / "2026-12-26-settings-package.json")
        cls.build = read(REPORTS / "2026-12-26-nonpassing-package.json")

    def test_same_two_packages(self):
        self.assertEqual(
            self.build["archive"]["revision"],
            "9016888aff0e3404ae69aadbf612aa64461cd16f",
        )
        versions = [
            bundle["archive"]["executable_sha256"]
            for bundle in (self.previous, self.build)
        ]
        self.assertNotEqual(*versions)
        self.assertEqual(versions, self.build["reports"]["programs"])
        self.assertEqual(versions, self.build["native"]["binaries"])
        self.assertEqual(self.build["onboarding"], self.previous["onboarding"])
        self.assertEqual(len(self.build["onboarding"]), 22)

    def test_no_real_pass_lost(self):
        data = self.build["reports"]
        self.assertEqual(data["driver"], sha(Path(fixture_counts.__file__)))
        self.assertEqual(data["suite"], sha(Path(expected_failures.__file__)))
        self.assertEqual(data["capture"], sha(Path(notice_probe.__file__)))
        self.assertCountEqual(
            [(r["version"], r["case"]) for r in data["rows"]],
            [
                (v, case)
                for v in ("Python 3.9.6", "Python 3.13.9")
                for case in expected_failures.CASES
            ],
        )
        for row in data["rows"]:
            expected = expected_failures.CASES[row["case"]][1]
            self.assertIs(row["marker"], expected)
            self.assertEqual(row["event_exit"], int(not expected))
            self.assertEqual(row["delivered"], [True, expected])
            if row["case"] in {"documented", "documented_positive"}:
                self.assertIn("\nCheck a service. ... skipped", row["report"])
            else:
                self.assertIn("expected failures=1)", row["report"])

    def test_real_cli_command(self):
        self.assertEqual(self.build["driver"], sha(Path(nonpassing_package.__file__)))
        rows = self.build["direct"]
        self.assertCountEqual(
            [(r["build"], r["case"]) for r in rows],
            [(i, k) for i in (0, 1) for k in expected_failures.CASES],
        )
        for r in rows:
            passed = expected_failures.CASES[r["case"]][1]
            self.assertEqual(r["executed"], ["success"] if passed else [])
            self.assertEqual(r["command_exit"], 0)
            self.assertIs(r["delivered"], r["build"] == 0 or passed)
            self.assertIs(r["empty"], not r["delivered"])
            self.assertEqual(r["empty"], bool(r["notice"]))
            self.assertEqual(r["empty"], r["exit"] != 0)

    def test_prior_python_limit_and_recovery(self):
        data = self.build["native"]
        self.assertEqual(data["driver"], self.build["reports"]["capture"])
        for name, digest in data["helpers"].items():
            self.assertEqual(sha(HERE / name), digest)
        self.assertCountEqual(
            [(r["build"], r["case"]) for r in data["rows"]],
            [(i, k) for i in (0, 1) for k in notice_probe.CASES],
        )
        self.assertCountEqual(data["mismatches"], [[0, "subtests"], [1, "subtests"]])
        for r in data["rows"]:
            self.assertEqual(r["command_exit"], 0)
            self.assertEqual(r["delivered"], r["exit"] == 0)
            self.assertEqual(r["empty"], not r["delivered"])
            self.assertEqual(r["empty"], bool(r["notice"]))
            self.assertEqual(
                r["delivered"], bool(r["executed"]) and r["case"] != "subtests"
            )
        self.assertCountEqual(
            [(r["verification"], r["interrupted"]) for r in data["upgrades"]],
            [(v, i) for v in (False, True) for i in (False, True)],
        )
        for r in data["upgrades"]:
            self.assertEqual(r["exit"], 0)
            self.assertEqual(r["first_exit"] != 0, r["interrupted"])
            self.assertEqual(r["restored_with_prior"], r["interrupted"])
            self.assertEqual(r["executions"], 1)
