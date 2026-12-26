import unittest
from pathlib import Path
from unittest.mock import Mock

import workload_rotation as trial
import workload_rotation_review as review
from exercise_receipts import read
from exercises import HERE, sha
from performance_review import measured

REPORT = HERE.parent / "reports/2026-12-26-workload-rotation.json"


class PerformanceRotation(unittest.TestCase):
    def test_interleaving_and_roster(self):
        first, second = trial.ORDER[:4], trial.ORDER[4:]
        clients = ["prior", "current", "pi", "opencode"]
        self.assertCountEqual(first, [["D11", c] for c in clients])
        self.assertCountEqual(second, [["D12", c] for c in clients])
        self.assertEqual([c for _, c in first], [c for _, c in reversed(second)])
        self.assertEqual(trial.session("prior"), ("prior", "orch"))
        self.assertEqual(trial.session("current"), ("current", "orch"))

    def test_gap_excludes_overlapping_drain(self):
        def call(a, b):
            return {"timing_ns": {"upstream": a * 1000000, "eof": b * 1000000}}

        self.assertEqual(
            review.intervals([call(10, 40), call(11, 24), call(30, 32), call(47, 50)]),
            [0, 0, 7],
        )
        for bad in [[call(20, 21), call(1, 8)], [call(4, 2)]]:
            with self.assertRaises(ValueError):
                review.intervals(bad)

    def test_missing_interpreter_is_not_a_failed_submission(self):
        log = Mock()
        log.read_bytes.return_value = b"dyld[123]: Library not loaded: missing"
        with self.assertRaises(RuntimeError):
            review.require_runtime(log)
        log.read_bytes.return_value = b"AssertionError: different output"
        review.require_runtime(log)

    def test_registration_and_review(self):
        report = read(REPORT)
        self.assertEqual(report["registration"], review.REG)
        plan = report["plan"]
        self.assertEqual(
            plan["sources"][Path(trial.__file__).name], sha(Path(trial.__file__))
        )
        self.assertEqual(
            report["reviewers"][Path(review.__file__).name], sha(Path(review.__file__))
        )
        self.assertEqual(
            plan["clients"]["current"]["sha256"],
            read(REPORT.parent / "2026-12-26-settings-package.json")["archive"][
                "executable_sha256"
            ],
        )
        rows = report["attempts"]
        self.assertEqual([[r["name"], r["client"]] for r in rows], trial.ORDER)
        self.assertEqual(len({r["session"] for r in rows}), len(rows))
        for key in trial.CAPS:
            usd = sum(
                r["usage"]["usd"] for r in rows if trial.session(r["client"])[0] == key
            )
            self.assertAlmostEqual(usd, report["cost"][key])
            self.assertLess(usd, trial.CAPS[key])
        for r in rows:
            self.assertFalse(r["usage"]["issues"])
            count = r["usage"]["observed"]["requests"]
            self.assertEqual(count, len(r["call_ms"]))
            self.assertEqual(count - 1, len(r["gap_ms"]))
            self.assertEqual(count, len(r["tools"]))
            check = r["independent"]
            self.assertEqual(check["delta"], r["delta"])
            self.assertEqual([measured(t) for t in check["raw"]], check["timing"])
            if check["behavior"]:
                self.assertEqual(
                    [t["size"] for t in check["timing"] if t["passed"]], [40, 10000]
                )
            if "benchmark_replay" in r:
                self.assertEqual(
                    r["observed"]["script"], r["benchmark_replay"]["script"]
                )
                self.assertEqual(r["delta"], r["benchmark_replay"]["delta"])
