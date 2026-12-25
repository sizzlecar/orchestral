"""Controls for a real failing test and an accidentally empty Cargo selection."""

import unittest
from dataclasses import replace
from pathlib import Path

from action_trace import Execution
from exercises import sha
from filter_receipts import ORDER, START, hit, read
from filter_scope import LIVE, PANEL

FAILURE = """
running 1 test
test events::tests::keeps_latest ... FAILED
left: Some(12)
right: Some(19)
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.00s
"""
SUCCESS = """
running 1 test
test schedule::ticks_at_boundary ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.00s
"""


class SelectionEvidence(unittest.TestCase):
    def test_named_failure_needs_the_assertion_and_correct_process_status(self):
        failure = Execution("cargo test --lib keeps_latest", 2, 2, 101, FAILURE)
        self.assertTrue(hit("alias", failure))
        for c in [
            replace(failure, exit_code=0),
            replace(failure, stdout=FAILURE.replace("Some(12)", "Some(99)")),
            replace(failure, end=None),
            replace(failure, command="printf 'saved output'"),
        ]:
            self.assertFalse(hit("alias", c))

    def test_empty_or_different_test_cannot_replace_a_real_pass(self):
        ok = Execution("cargo test --lib ticks_at_boundary", 2, 2, 0, SUCCESS)
        self.assertTrue(hit("target", ok))
        for c in [
            replace(ok, stdout="running 0 tests"),
            replace(ok, stdout=SUCCESS.replace("ticks_at_boundary", "other")),
            replace(ok, complete_output=False),
            replace(ok, interactive=True),
        ]:
            self.assertFalse(hit("target", c))

    def test_registered_package_and_reconciled_totals(self):
        data = read(LIVE)
        scope = read(LIVE.with_name("2026-12-26-filter-scope.json"))
        self.assertEqual(scope["panel"], sha(PANEL))
        self.assertEqual(scope["live"], sha(LIVE))
        self.assertEqual(
            scope["driver"], sha(Path(__file__).with_name("filter_scope.py"))
        )
        pkg = read(LIVE.with_name("2026-12-26-redirected-package.json"))["verified"]
        self.assertEqual(data["plan"]["clients"]["orch"], pkg["executable_sha256"])
        self.assertEqual(data["plan"]["build"], pkg["revision"])
        self.assertEqual(set(data["cases"]), set(ORDER))
        for case, arms in ORDER.items():
            group = data["cases"][case]
            self.assertEqual(list(group["rows"]), arms)
            self.assertAlmostEqual(
                group["usd"], sum(r["estimated_usd"] for r in group["rows"].values())
            )
            for arm, row in group["rows"].items():
                times = scope["timing"][case][arm]
                self.assertEqual(times["request_ms"] + times["outside_ms"], row["ms"])
                self.assertEqual(len(times["between_requests_ms"]) + 1, row["requests"])
                self.assertEqual(row["commands"][0]["command"], START[case])
                self.assertEqual(row["commands"][0]["exit"], 0)
                self.assertGreater(
                    row["first_matching_batch"], row["commands"][0]["end"]
                )
