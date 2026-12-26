import unittest
from collections import Counter
from pathlib import Path

import notice_probe
import unittest_events
from exercise_receipts import read
from exercises import HERE, sha

REPORTS = HERE.parent / "reports"
NOTICES = REPORTS / "2026-12-26-test-notices.json"


class AdvisoryTest(unittest.TestCase):
    def test_confirmed_effects_and_reported_notices(self):
        report = read(NOTICES)
        prev = read(REPORTS / "2026-12-26-unittest-delivery.json")
        self.assertEqual(report["driver"], sha(Path(notice_probe.__file__)))
        for path, digest in report["helpers"].items():
            self.assertEqual(digest, sha(HERE / path))
        self.assertEqual(report["binaries"][0], prev["binaries"][1])
        self.assertEqual(report["configuration"], prev["config"])
        self.assertEqual(len(set(report["binaries"])), 2)
        self.assertCountEqual(
            [(r["build"], r["case"]) for r in report["rows"]],
            [(i, k) for k in notice_probe.CASES for i in [0, 1]],
        )
        failures = []
        for row in report["rows"]:
            case = row["case"]
            marker = notice_probe.CASES[case][1]
            self.assertEqual(row["command_exit"], 0)
            self.assertEqual(row["executed"], [marker] if marker else [])
            self.assertEqual(row["delivered"], row["exit"] == 0)
            self.assertEqual(row["empty"], not row["delivered"])
            if row["delivered"] != bool(marker):
                failures.append([row["build"], case])
            if row["build"]:
                self.assertEqual(bool(row["notice"]), row["empty"])
                if row["empty"]:
                    self.assertIn("confirmed passing test", row["notice"])
            else:
                self.assertEqual(bool(row["notice"]), case == "cross_runner")
        self.assertEqual(failures, report["mismatches"])
        self.assertCountEqual(
            failures,
            [
                [0, "subtests"],
                [1, "subtests"],
                [0, "fixture"],
                [0, "fixture_quiet"],
                [0, "fixture_verbose"],
            ],
        )

    def test_interrupted_runs_require_original_version(self):
        cases = read(NOTICES)["upgrades"]
        self.assertCountEqual(
            [(v["verification"], v["interrupted"]) for v in cases],
            [(a, b) for a in (True, False) for b in (True, False)],
        )
        for row in cases:
            self.assertEqual(row["restored_with_prior"], row["interrupted"])
            self.assertEqual(row["first_exit"] != 0, row["interrupted"])
            self.assertEqual(row["exit"], 0)
            self.assertEqual(row["executions"], 1)

    def test_event_runner_does_not_turn_a_late_failure_into_a_pass(self):
        report = read(REPORTS / "2026-12-26-unittest-events.json")
        self.assertEqual(report["driver"], sha(Path(unittest_events.__file__)))
        self.assertEqual(report["binary"], read(NOTICES)["binaries"][1])
        self.assertEqual(
            report["helper"],
            "88883178e30a14cea3da7cf6adb1f00580be30f2a43fee6c66b437b77111f6b9",
        )
        rows = report["rows"]
        expected = Counter(dict.fromkeys(unittest_events.CASES, 1))
        expected.update(
            dict.fromkeys(("partial", "skipped", "setup", "later_failure"), 4)
        )
        self.assertEqual(Counter(r["case"] for r in rows), expected)
        for row in rows:
            _, marker, passed = unittest_events.CASES[row["case"]]
            self.assertEqual(row["marker"], marker)
            self.assertEqual(row["delivered"], passed)
            self.assertEqual(row["command_exit"], int(not passed))
            self.assertEqual(row["exit"] == 0, passed)
