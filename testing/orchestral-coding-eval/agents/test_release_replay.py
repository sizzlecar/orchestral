"""Reject incomplete or ambiguous runtime release evidence."""

import tempfile
import unittest
from pathlib import Path

from release_replay import COMMANDS, GROUPS, audit, inventory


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
        from release_replay import REPORTS, read

        baseline = read(REPORTS / "2026-12-26-release-replay.json")
        for groups, file, count in (
            (GROUPS, "release-replay", 60),
            (COMMANDS, "release-commands", 45),
        ):
            with self.subTest(report=file):
                report = read(REPORTS / f"2026-12-26-{file}.json")
                for key in ("revision", "cli", "source", "driver", "rustc"):
                    self.assertEqual(report[key], baseline[key])
                self.assertEqual(len(report["rows"]), count)
                self.verify_report(groups, report)
        self.assertFalse(set(inventory(COMMANDS)) & set(inventory(GROUPS)))
        self.assertEqual(set(COMMANDS + GROUPS), {f"C{i:02}" for i in range(1, 13)})

    def test_packaged_controls_and_limited_reference_continuity(self):
        import packaged_controls
        import release_replay
        from release_replay import DRIVER, REPORTS, read, sha

        delivery = read(REPORTS / "2026-12-26-stdlib-imports.json")
        package = delivery["archive"]
        controls = read(REPORTS / "2026-12-26-package-controls.json")
        self.assertEqual(controls["source"], delivery["source"])
        self.assertEqual(controls["driver"], sha(DRIVER))
        self.assertEqual(controls["launcher"], sha(Path(packaged_controls.__file__)))
        self.assertEqual(controls["auditor"], sha(Path(release_replay.__file__)))
        self.assertEqual(len(controls["rows"]), 40)
        self.verify_report(packaged_controls.GROUPS, controls, package)

        data = read(REPORTS / "2026-12-26-package-references.json")
        self.assertEqual(data["binary"], package["executable_sha256"])
        self.assertEqual(
            data["driver"], sha(Path(__file__).with_name("archive_continuity.py"))
        )
        self.assertTrue(data["references"])
        self.assertEqual([r["repetition"] for r in data["rows"]], list(range(1, 6)))
        for row in data["rows"]:
            self.assertEqual(row["advertised_tokens"], 32768)
            self.assertEqual(row["executions"], 1)
            self.assertEqual(row["processes"], 4)
            self.assertTrue(row["labels_and_hidden_line_restored"])
            self.assertFalse(row["foreign_content_visible"])
            self.assertEqual(row["denial"], "artifact_reference_invalid")
            self.assertGreater(row["initial_snapshot_requests"], 0)
            self.assertGreater(row["refreshed_snapshot_requests"], 0)
            self.assertGreater(row["summary_requests_without_references"], 0)
            self.assertEqual(
                row["strategies"]["model-assisted"],
                row["summary_requests_without_references"],
            )
            self.assertGreater(
                row["strategies"][
                    "deterministic-extractive/fallback:input_capacity_exceeded"
                ],
                0,
            )

    def verify_report(self, groups, report, package=None):
        from release_replay import DELIVERY, read, sha

        if package is None:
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
            self.assertEqual(audit(logs, receipt, groups)["rows"], report["rows"])
            if groups == COMMANDS:
                search = next(r for r in receipt["rows"] if r["case"] == "C01")
                search["ms"] = 2001
                with self.assertRaises(AssertionError):
                    audit(logs, receipt, groups)

    def test_streak_stops_before_fourth_dispatch_but_changed_path_works(self):
        from release_replay import DELIVERY, REPORTS, read

        report = read(REPORTS / "2026-12-26-release-streak.json")
        self.assertEqual(
            report["binary"], read(DELIVERY)["package"]["executable_sha256"]
        )
        self.assertEqual(report["rows"], [[False, 4, 3, 0, 1], [True, 5, 3, 1, 0]] * 5)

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
