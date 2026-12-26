"""Reconcile fault attribution with the same public workload and immutable manifest IDs."""

import unittest
from pathlib import Path

import budget_moved
import verification_sensitivity as sensitivity
from exercise_receipts import read
from exercises import HERE, sha

REPORTS = HERE.parent / "reports"


class TestBudgetRepairs(unittest.TestCase):
    def test_distinct_receipts_and_diagnostics(self):
        source = REPORTS / "2026-12-26-verification-paths.json"
        data = read(REPORTS / "2026-12-26-budget-moved.json")
        self.assertEqual(sha(source), data["index"])
        self.assertEqual(sha(Path(budget_moved.__file__)), data["script"])
        rows = data["rows"]
        self.assertEqual(len({r["manifest"] for r in rows}), 85)
        for r, ref in zip(rows, read(source)["rows"], strict=True):
            for key in ("manifest", "status", "arm", "binary", "gap"):
                self.assertEqual(r.get(key), ref.get(key))
            if r.get("actual_e0382"):
                self.assertEqual(r["category"], "observed_e0382")
                self.assertTrue(r["first_plugin_edit_reads_after_move"])
                self.assertTrue(r["first_plugin_compilation"])
                self.assertEqual(r["diagnostic"], data["source_error"])
                self.assertTrue(r["subsequent_success"])
            if r["category"] == "corrected_before_first_test" and not r["gap"]:
                a, b, t = r["turn2_request_numbers"]
                self.assertTrue(a < b < t)
        self.assertEqual(data["native"], budget_moved.summarize(rows))
        self.assertEqual(
            data["aligned"], budget_moved.summarize([r for r in rows if not r["gap"]])
        )
        for arm, values in zip(
            ("orch", "pi", "opencode"),
            [(36, 25, 10, 14), (24, 18, 11, 7), (24, 11, 9, 2)],
            strict=True,
        ):
            part = data["native"][arm]
            self.assertEqual(
                (
                    part["tested"],
                    part["initial_moved_read"],
                    part["categories"]["corrected_before_first_test"],
                    part["categories"]["observed_e0382"],
                ),
                values,
            )

    def test_fallback_cli_control(self):
        d = read(REPORTS / "2026-12-26-fallback-cli-sensitivity.json")
        self.assertEqual(d["base"], sensitivity.BASE)
        self.assertEqual(d["driver"], sha(Path(sensitivity.__file__)))
        self.assertEqual(d["config"], sha(sensitivity.CARGO))
        self.assertEqual(d["task"], sensitivity.EMPTY)
        self.assertEqual(d["args"][-2:], ["--", "--exact"])
        first, bad, last = d["cases"]
        self.assertEqual(first["source"], last["source"])
        self.assertNotEqual(first["source"], bad["source"])
        self.assertEqual(
            [r["summary"] for r in d["cases"]],
            [{d["args"][-3]: x} for x in ("ok", "FAILED", "ok")],
        )
        self.assertEqual(len({r["output"] for r in d["cases"]}), 3)
