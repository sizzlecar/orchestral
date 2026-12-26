"""Control the first-edit API, CLI, suite and documentation groups independently."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

from exercises import snapshot
from idle_coverage import API, CLI, SUITE, checked_flags, coverage
from test_idle_check import EXTRA, REFERENCE, prepare


class ReceiptTests(unittest.TestCase):
    def test_fail_closed_on_missing_or_contradictory_receipt(self):
        data = dict.fromkeys(API | CLI | SUITE, True)
        result = {"timeout": False, "exit": 1, "behavior": False}
        with self.assertRaisesRegex(ValueError, "unreconciled"):
            checked_flags(result, json.dumps(data).encode())
        del data["random_union"]
        with self.assertRaisesRegex(ValueError, "incomplete"):
            checked_flags(result, json.dumps(data).encode())
        with self.assertRaisesRegex(ValueError, "no completed"):
            checked_flags({**result, "timeout": True}, b"")

    def test_links_are_never_executed(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "meter_timing.py").symlink_to("missing-file")
            with self.assertRaisesRegex(ValueError, "linked files"):
                coverage(root)


@unittest.skipUnless(sys.platform == "darwin", "requires sandbox-exec")
class SnapshotTests(unittest.TestCase):
    def replay(self, code="", extra="", docs=False):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            prepare(root, code, extra)
            (root / "LOCAL_NOTES.txt").write_text("Do not modify --idle-ns")
            if docs:
                (root / "README.md").write_text(
                    "python3 meter_timing.py LOG --idle-ns 1"
                )
            before = snapshot(root)
            report = coverage(root)
            self.assertEqual(snapshot(root), before)
        self.assertEqual(report, json.loads(json.dumps(report)))
        self.assertEqual(report["docs_files"], ["README.md"] if docs else [])
        self.assertEqual(len(report["checks"]), 19)
        return report

    def test_unchanged_fixture_meets_none_of_the_four_groups(self):
        data = self.replay()
        self.assertTrue(data["checks"]["suite_passed"])
        self.assertTrue(data["checks"]["cli_invalid"])
        self.assertFalse(any(data[k] for k in ("api", "cli", "tests", "docs")))

    def test_api_only_is_distinct_from_cli_and_tests(self):
        data = self.replay(REFERENCE.partition('if __name__ == "__main__":')[0])
        self.assertTrue(data["api"])
        self.assertFalse(data["cli"] or data["tests"] or data["docs"])

    def test_functional_change_without_new_tests_or_notes(self):
        data = self.replay(REFERENCE)
        self.assertTrue(data["api"] and data["cli"])
        self.assertFalse(data["tests"] or data["docs"])

    def test_new_tests_and_notes_cannot_hide_a_boundary_regression(self):
        data = self.replay(REFERENCE.replace(">= idle_ns", "> idle_ns"), EXTRA, True)
        self.assertTrue(data["tests"] and data["docs"])
        self.assertFalse(data["api"] or data["cli"])

    def test_complete_reference(self):
        data = self.replay(REFERENCE, EXTRA, True)
        self.assertTrue(all(data[k] for k in ("api", "cli", "tests", "docs")))
