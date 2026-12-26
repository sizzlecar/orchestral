import unittest

from frozen_empty_delivery import REFERENCE, check, read

REPORT = REFERENCE.parent / "2026-12-26-frozen-empty-delivery.json"


class FrozenEmptyTests(unittest.TestCase):
    def test_verdict_is_independent_of_delivered_claim(self):
        report = read(REPORT)
        check(report)
        for row in report["rows"]:
            self.assertEqual(row["accepted"], row["executed"])
            if not row["executed"]:
                self.assertEqual(row["claim"], row["arm"] == "orch")

    def test_reject_missing_repeat_and_tampered_evidence(self):
        report = read(REPORT)
        report["rows"].pop()
        with self.assertRaises(AssertionError):
            check(report)
        for key, value in (
            ("accepted", True),
            ("claim", False),
            ("command_exit", 1),
            ("executed", True),
            ("stdout", ""),
        ):
            with self.subTest(key=key):
                report = read(REPORT)
                row = next(
                    r
                    for r in report["rows"]
                    if not r["selected"] and r["arm"] == "orch"
                )
                row[key] = value
                with self.assertRaises(AssertionError):
                    check(report)
