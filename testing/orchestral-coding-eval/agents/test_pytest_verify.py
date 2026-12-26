"""Run with PYTEST_VERIFY_REPORT=<local comparison JSON> to audit the receipts."""

import hashlib
import json
import os
import unittest
from collections import Counter
from pathlib import Path

import pytest_verify
from exercises import HERE, sha


class PytestReports(unittest.TestCase):
    def test_known_positive_and_negative_events(self):
        outcome = pytest_verify.validate
        self.assertTrue(
            outcome(
                [
                    "start",
                    "test_optional skipped",
                    "test_expected xfail",
                    "test_present passed",
                    "end 0",
                ],
                ["failure", "positive"],
                ("skip", "xfail", "pass"),
                0,
            )
        )
        self.assertFalse(
            outcome(
                ["start", "test_optional skipped", "test_expected xfail", "end 0"],
                ["failure"],
                ("skip", "xfail"),
                0,
            )
        )

    def test_incomplete_or_duplicate_execution(self):
        complete = ["start", "test_present passed", "end 0"]
        for events, markers in [
            (complete + complete, ["positive"]),
            (complete[:-1], ["positive"]),
            (complete, []),
            (complete, ["positive", "positive"]),
            (complete, ["unexpected"]),
            (["start", "test_optional skipped", "end 0"], ["positive"]),
        ]:
            with self.assertRaises(AssertionError):
                pytest_verify.validate(events, markers, ("pass",), 0)
        with self.assertRaises(AssertionError):
            pytest_verify.validate(
                ["start", "test_present passed", "end 1"], ["positive"], ("pass",), 1
            )

    def test_cases(self):
        cases = list(pytest_verify.cases())
        self.assertEqual(
            Counter(row[-1] for row in cases),
            {"basic": 15, "filter": 6, "supplemental": 4},
        )
        self.assertEqual(len(cases), len({r[0] for r in cases}))
        for mode in ("verbose", "default", "quiet"):
            self.assertEqual(
                [row[3] for row in cases if row[0].startswith(mode + "_filter_")],
                [("skip",), ("pass",)],
            )

    @unittest.skipUnless(
        os.getenv("PYTEST_VERIFY_REPORT"), "set PYTEST_VERIFY_REPORT for CLI evidence"
    )
    def test_recorded_reports(self):
        data = json.loads(Path(os.environ["PYTEST_VERIFY_REPORT"]).read_bytes())
        self.assertEqual(data["driver"], sha(Path(pytest_verify.__file__)))
        self.assertEqual(len(set(data["cli"])), 2)
        for name, digest in data["helpers"].items():
            self.assertEqual(sha(HERE / name), digest)
        for spec, row in zip(pytest_verify.cases(), data["rows"], strict=True):
            name, args, _, selected, group = spec
            with self.subTest(case=name):
                self.assertEqual(
                    (row["case"], row["flags"], row["group"]), (name, list(args), group)
                )
                verified = pytest_verify.validate(
                    row["events"], row["markers"], selected, row["exit"]
                )
                self.assertIs(verified, row["positive"])
                self.assertEqual(
                    row["streams_sha256"][1], hashlib.sha256(b"").hexdigest()
                )
                self.assertNotIn("/private/", row["stdout_redacted"])
                self.assertNotIn("/Users/", row["stdout_redacted"])
                for build in ("control", "candidate"):
                    evidence = row[build]
                    self.assertEqual(
                        (evidence["command_exit"], evidence["executions"]), (0, 1)
                    )
                    self.assertTrue(
                        evidence["streams_match"] and evidence["model_saw_report"]
                    )
                    blocked = (
                        build == "candidate"
                        and group != "supplemental"
                        and not verified
                    )
                    self.assertEqual(
                        (
                            evidence["exit"],
                            evidence["delivered"],
                            bool(evidence["notice"]),
                            evidence["empty"],
                        ),
                        (int(blocked), not blocked, blocked, blocked),
                    )
