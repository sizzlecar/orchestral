import unittest
from pathlib import Path

import fixture_counts
import notice_probe
from exercise_receipts import read
from exercises import HERE, sha

REPORTS = HERE.parent / "reports"
SAMPLE = REPORTS / "2026-12-26-fixture-counts.json"
NATIVE = REPORTS / "2026-12-26-fixture-recovery.json"


class FixtureCountsTest(unittest.TestCase):
    def test_same_reports_and_named_skips(self):
        data = read(SAMPLE)
        package = read(REPORTS / "2026-12-26-fragment-package.json")["archive"]
        self.assertEqual(data["programs"][0], package["executable_sha256"])
        self.assertEqual(len(set(data["programs"])), 2)
        self.assertEqual(data["driver"], sha(Path(fixture_counts.__file__)))
        self.assertEqual(data["capture"], sha(Path(notice_probe.__file__)))
        self.assertEqual(
            data["helper"], read(REPORTS / "2026-12-26-unittest-events.json")["helper"]
        )
        legacy, modern = "Python 3.9.6", "Python 3.13.9"
        self.assertCountEqual(
            [(r["version"], r["case"]) for r in data["rows"]],
            [(v, k) for v in (legacy, modern) for k in fixture_counts.CASES],
        )
        mixed = {"setup_first", "method_first", "several"}
        for row in data["rows"]:
            name = row["case"]
            expected = fixture_counts.CASES[name][1]
            self.assertIs(row["marker"], expected)
            self.assertEqual(row["event_exit"], int(not expected))
            prior = expected or name in mixed or name == "compact"
            if row["version"] == legacy and name == "partial":
                prior = False
            fixed = row["version"] == modern and name in mixed
            if fixed:
                self.assertIn("setUpClass (test_suite.Offline)", row["report"])
                self.assertIn("test_suite.Check.test_", row["report"])
                count = 2 if name == "several" else 1
                self.assertIn(f"Ran {count} test", row["report"])
                self.assertIn(f"OK (skipped={count + 1})", row["report"])
            self.assertEqual(row["delivered"], [prior, prior and not fixed])

    def test_native_delivery_and_upgrades(self):
        data = read(NATIVE)
        self.assertEqual(data["binaries"], read(SAMPLE)["programs"])
        self.assertEqual(data["driver"], read(SAMPLE)["capture"])
        for path, digest in data["helpers"].items():
            self.assertEqual(digest, sha(HERE / path))
        self.assertCountEqual(
            [(r["build"], r["case"]) for r in data["rows"]],
            [(i, k) for i in (0, 1) for k in notice_probe.CASES],
        )
        failures = []
        for row in data["rows"]:
            marker = notice_probe.CASES[row["case"]][1]
            self.assertEqual(row["executed"], [marker] if marker else [])
            self.assertEqual(row["command_exit"], 0)
            self.assertEqual(row["delivered"], row["exit"] == 0)
            self.assertEqual(row["empty"], not row["delivered"])
            self.assertEqual(row["empty"], bool(row["notice"]))
            if row["delivered"] != bool(marker):
                failures.append([row["build"], row["case"]])
        self.assertCountEqual(failures, [[0, "subtests"], [1, "subtests"]])
        self.assertCountEqual(data["mismatches"], failures)
        self.assertCountEqual(
            [(v["verification"], v["interrupted"]) for v in data["upgrades"]],
            [(a, b) for a in (True, False) for b in (True, False)],
        )
        for r in data["upgrades"]:
            self.assertEqual(r["first_exit"] != 0, r["interrupted"])
            self.assertEqual(r["restored_with_prior"], r["interrupted"])
            self.assertEqual(r["executions"], 1)
            self.assertEqual(r["exit"], 0)
