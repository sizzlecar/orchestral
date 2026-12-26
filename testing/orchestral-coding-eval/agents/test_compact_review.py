import unittest

from checks.compact.check import cases
from checks.node_tests.check import totals
from compact_review import REG
from exercise_receipts import read
from exercises import HERE, sha


class Review(unittest.TestCase):
    def test_duplicate_or_inconsistent_suite_counters_are_not_evidence(self):
        report = "ℹ tests 3\nℹ pass 1\nℹ fail 0\nℹ cancelled 0\nℹ skipped 2\nℹ todo 0\n"
        self.assertEqual(totals(report)["pass"], 1)
        for bad in ("", report * 2, report.replace("pass 1", "pass 3")):
            with self.assertRaises(ValueError):
                totals(bad)

    def test_receipt_bindings(self):
        reports = HERE.parent / "reports"
        data = read(reports / "2026-12-26-compact.json")
        cli = read(reports / "2026-12-26-node-release.json")["archive"][
            "executable_sha256"
        ]
        self.assertEqual(data["clients"]["orch"]["sha256"], cli)
        self.assertEqual(data["registration"], REG)
        self.assertEqual(data["planned"], data["recorded"])
        self.assertEqual(data["missing"], [])
        self.assertTrue(data["metering_complete"])
        self.assertEqual(
            [r["client"] for r in data["attempts"]], ["orch", "pi", "opencode"]
        )
        for name, digest in data["reviewers"].items():
            self.assertEqual(sha(HERE / name), digest)
        self.assertEqual(
            sha(HERE / "checks/compact/check.py"),
            data["design"]["sources"]["checks/compact/check.py"],
        )
        for row in data["attempts"]:
            flags = row["checks"]["cli"]
            self.assertEqual(set(flags["observed"]), {r[0] for r in cases()})
            self.assertEqual(flags["behavior"], all(flags["observed"].values()))
            self.assertEqual(row["usage"]["observed"]["requests"], len(row["tools"]))
        self.assertAlmostEqual(
            sum(r["usage"]["usd"] for r in data["attempts"]), data["estimated_usd"]
        )
