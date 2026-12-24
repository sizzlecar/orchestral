import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import diagnosis_review as review
import nested_cases
from exercises import save, sha


class ScopeTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.folder = Path(root.name)
        self.tasks = nested_cases.cases()
        self.entry = ["DN1", 1, "orch"]
        self.attempt = self.folder / "DN1-1-orch"
        (self.attempt / "turn-1").mkdir(parents=True)
        self.delta = self.attempt / "turn-1/delta.json"
        save(self.attempt / "window.json", {"order": self.entry})
        save(self.attempt / "result.json", {"delivered": True})
        self.invoice = {
            "result_digest": sha(self.attempt / "result.json"),
            "delivered": True,
        }

    def hold(self, changes):
        save(self.delta, changes)
        return review.scope_hold(self.tasks[self.entry[0]], self.attempt, self.entry)

    def test_deferred_rows_are_bound_to_the_whole_submission_and_never_scored(self):
        changes = {
            "core/orchestral-core/src/lib.rs": {},
            "plugins/other/src/lib.rs": {},
        }
        held = self.hold(changes)

        def confirm(row):
            return review.confirm_hold(
                self.tasks["DN1"], self.attempt, self.entry, row, self.invoice
            )

        self.assertIsNone(held["verified"])
        self.assertIsNone(held["log"])
        self.assertIsNone(held["exit"])
        self.assertTrue(confirm(held))
        for changed in (
            {"verified": True},
            {"exit": 0},
            {"result": "other"},
            {"receipt": "ok"},
        ):
            with self.assertRaises(ValueError):
                confirm({**held, **changed})
        self.assertIsNone(self.hold({"core/orchestral-core/src/lib.rs": {}}))
        with self.assertRaises(ValueError):
            confirm(held)

    def test_only_registered_changes_are_dispatched(self):
        for child in ("src", "tests"):
            self.assertIsNone(self.hold({f"core/orchestral-core/{child}/part.rs": {}}))
        self.assertIsNotNone(self.hold({"core/orchestral-core/src/lib.rs": None}))
        self.assertIsNotNone(self.hold({"core/orchestral-core/build.rs": {}}))
        for path in ("../other", "/tmp/x.rs", "core/orchestral-core/src/../other.rs"):
            with self.assertRaises(ValueError):
                self.hold({path: {}})
        self.entry[0] = "D09"
        save(self.attempt / "window.json", {"order": self.entry})
        self.assertIsNone(
            self.hold({"plugins/orchestral-agent-claude/src/history.rs": {}})
        )
        self.assertIsNotNone(self.hold({"other/unknown.rs": {}}))

    def test_later_checks_run_and_unrelated_errors_still_abort(self):
        self.hold({"other/unknown.rs": {}})
        entry = ["DN1", 1, "pi"]
        dest = self.folder / "DN1-1-pi"
        (dest / "turn-1").mkdir(parents=True)
        save(dest / "window.json", {"order": entry})
        delta = dest / "turn-1/delta.json"
        save(delta, {"core/orchestral-core/src/lib.rs": {}})
        reg = self.folder / "registration.json"
        plan = {"panel": "nested", "cases": self.tasks, "order": [self.entry, entry]}
        save(reg, plan)

        def check(task, output, *, attempt):
            self.assertEqual(attempt, dest)
            output.mkdir()
            (output / "cargo.log").write_text("sample")
            save(
                output / "checks.json",
                {
                    "task": task["id"],
                    "verified": False,
                    "exit": 101,
                    "delta": sha(delta),
                },
            )

        with (
            patch.object(review, "design", return_value=plan),
            patch.object(
                review,
                "collect",
                return_value={"recorded": 80, "missing": [], "plan_digest": "plan"},
            ),
            patch.object(
                review.shutil,
                "disk_usage",
                return_value=type("Free", (), {"free": 10 * 2**30})(),
            ),
            patch.object(
                review.diagnosis_checks, "assess", side_effect=check
            ) as runner,
        ):
            out = self.folder / "output"
            with patch("builtins.print"):
                review.review(self.folder, None, reg, out)
            report = review.read(out / "review.json")
            self.assertEqual(report["pending"], 1)
            self.assertEqual([r["verified"] for r in report["rows"]], [None, False])
            self.assertEqual(runner.call_count, 1)
            runner.side_effect = ValueError("unexpected check failure")
            with (
                patch("builtins.print"),
                self.assertRaisesRegex(ValueError, "unexpected check failure"),
            ):
                review.review(self.folder, None, reg, self.folder / "another")
