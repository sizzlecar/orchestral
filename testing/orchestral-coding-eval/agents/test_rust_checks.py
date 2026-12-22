import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import rust_checks as checks
from report_cases import reports


class RustChecksTest(unittest.TestCase):
    def test_existing_tests_and_independent_assertion_run_exactly_once(self):
        tests = [*sorted(checks.EXPECTED), "independent_example"]

        def check(rows):
            lines = [f"test {test} ... ok" for test in rows]
            lines.append(f"test result: ok. {len(rows)} passed; 0 failed;")
            return checks.test_results(0, "\n".join(lines), [tests[-1]])["verified"]

        self.assertTrue(check(tests))
        for bad in (tests[:-1], tests[1:], tests * 2, [], tests + [tests[-1]]):
            self.assertFalse(check(bad))

    def test_report_percentiles_preserve_boundaries_and_earlier_contracts(self):
        for turn in range(4):
            rows = {case["sample"]: case["summary"] for case in reports(turn)}
            self.assertEqual(rows["20"]["agent_wall_time_p95_ms"], 329)
            self.assertEqual(rows["21"]["agent_wall_time_p95_ms"], 366)
            self.assertEqual(rows["partial"]["not_run"], 3)
            self.assertEqual(rows["partial"]["repairs_verified"], 3)
            self.assertEqual(rows["partial"]["pass_rate"], 0.4)
            self.assertIsNone(rows["empty"]["pass_rate"])
            if turn in (1, 2):
                self.assertEqual(rows["partial"]["successful_wall_time_p50_ms"], 12)
            else:
                self.assertNotIn("successful_wall_time_p50_ms", rows["partial"])
            if turn == 2:
                self.assertEqual(rows["partial"]["successful_wall_time_p95_ms"], 101)
            else:
                self.assertNotIn("successful_wall_time_p95_ms", rows["partial"])
            if turn == 3:
                self.assertEqual(
                    rows["timeout"]["successful_wall_time"],
                    {"count": 0, "p50_ms": None, "p95_ms": None},
                )
                self.assertEqual(
                    rows["missing"]["successful_wall_time"],
                    {"count": 3, "p50_ms": 17, "p95_ms": 27},
                )
            else:
                self.assertNotIn("successful_wall_time", rows["partial"])

    def test_candidate_controlled_build_changes_never_reach_sandbox(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            folder = root / "turn-1"
            folder.mkdir()
            (root / "initial.json").write_text("{}")
            with (
                patch.object(checks.practice, "prepare"),
                patch.object(checks, "snapshot", return_value=({}, {})),
                patch.object(checks, "inspect") as run,
            ):
                for path in ["build.rs", "Cargo.lock", ".cargo/config.toml", "../a.md"]:
                    (folder / "delta.json").write_text(json.dumps({path: {}}))
                    with self.assertRaises(ValueError):
                        checks.assess({"id": "D20"}, root, 1, root / "result")
                run.assert_not_called()
