"""Reject incomplete or ambiguous C07–12 release evidence."""

import tempfile
import unittest
from pathlib import Path

from release_replay import audit, inventory


class ReleaseReplayTest(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.logs = Path(d.name)
        self.receipt = {"rows": [], "harnesses": {}}
        for name, (case, target) in inventory().items():
            self.receipt["harnesses"][target] = "0" * 64
            for rep in range(1, 6):
                self.receipt["rows"].append(
                    {"case": case, "rep": rep, "test": name, "ms": 1, "ok": True}
                )
                path = self.logs / f"{case}-{rep}-{name.split('::')[-1]}.log"
                path.write_text(
                    f"running 1 test\ntest {name} ... ok\ntest result: ok. 1 passed; "
                    "0 failed; 0 ignored; 0 measured; 10 filtered out; finished in 0.02s\n"
                )

    def test_complete_inventory(self):
        self.assertEqual(len(audit(self.logs, self.receipt)["rows"]), 60)

    def test_duplicate_cannot_replace_missing(self):
        rows = self.receipt["rows"]
        rows[0] = rows[1]
        with self.assertRaises(KeyError):
            audit(self.logs, self.receipt)

    def test_zero_or_ignored_or_mismatched_test_cannot_count(self):
        path = next(self.logs.iterdir())
        text = path.read_text()
        for bad in (
            "running 0 tests\n",
            text.replace(" ... ok", " ... ignored"),
            text.replace("test ", "test other::"),
            text + text,
        ):
            path.write_text(bad)
            with self.assertRaises(AssertionError):
                audit(self.logs, self.receipt)

    def test_extra_attempt_cannot_be_silently_discarded(self):
        (self.logs / "another.log").touch()
        with self.assertRaises(AssertionError):
            audit(self.logs, self.receipt)


class PublishedReleaseTest(unittest.TestCase):
    def test_published_receipts_match_frozen_inventory_and_package(self):
        from release_replay import DELIVERY, REPORTS, read, sha

        report = read(REPORTS / "2026-12-26-release-replay.json")
        package = read(DELIVERY)["package"]
        self.assertEqual(report["revision"], package["revision"])
        self.assertEqual(report["cli"], package["executable_sha256"])
        with tempfile.TemporaryDirectory() as directory:
            logs = Path(directory)
            receipt = {"harnesses": report["harnesses"], "rows": []}
            for row in report["rows"]:
                short = row["test"].split("::")[-1]
                path = logs / f"{row['case']}-{row['rep']}-{short}.log"
                self.assertEqual(path.parent, logs)
                with path.open("xb") as file:
                    file.write(row["output"].encode())
                self.assertEqual(sha(path), row["sha256"])
                receipt["rows"].append(
                    {k: row[k] for k in ("case", "rep", "test", "ok", "ms")}
                )
            self.assertEqual(audit(logs, receipt)["rows"], report["rows"])

    def test_continuity_has_all_three_capacities_and_no_foreign_content(self):
        from release_replay import DELIVERY, REPORTS, read

        report = read(REPORTS / "2026-12-26-release-continuity.json")
        self.assertEqual(
            report["binary"], read(DELIVERY)["package"]["executable_sha256"]
        )
        self.assertTrue(report["references"])
        cases = {(cap, rep) for cap in (None, 32768, 131072) for rep in range(1, 6)}
        for row in report["rows"]:
            cases.remove((row["advertised_tokens"], row["repetition"]))
            self.assertTrue(row["labels_and_hidden_line_restored"])
            self.assertFalse(row["foreign_content_visible"])
            self.assertEqual(row["denial"], "artifact_reference_invalid")
            self.assertEqual(row["executions"], 1)
            self.assertEqual(row["processes"], 4)
        self.assertFalse(cases)
