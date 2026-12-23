import tempfile
import unittest
from pathlib import Path

from pending_preflight import check_run, save


class PendingProofTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        self.plan = {
            "base": "base",
            "suite": "suite",
            "runner": "runner",
            "native": {"cargo-config.toml": "cargo"},
        }
        test = {"pass_to_pass": ["stable"], "fail_to_pass": ["bug"]}
        self.tasks = {"example": {"checks": [test]}}
        cases = {}
        for label, code in [("reference", 0), ("regression", 101)]:
            bad = ["bug"] if code else []
            cases[label] = {
                "passed": code == 0,
                "commands": [
                    {
                        **test,
                        "failed_tests": bad,
                        "missing_tests": bad,
                        "process": {
                            "exit_code": code,
                            "timed_out": False,
                            "output_limit": False,
                        },
                    }
                ],
            }
            folder = self.path / "example" / label / "0"
            folder.mkdir(parents=True)
            (folder / "stdout.txt").write_text(
                "test stable ... ok\ntest bug ... "
                + ("FAILED" if code else "ok")
                + "\n"
            )
        self.report = {
            "mode": "validation",
            "attempts": [],
            "base_commit": "base",
            "suite_digest": "suite",
            "execution": {
                "runner_binary_digest": "runner",
                "cargo_config_digest": "cargo",
                "tasks": ["example"],
                "warm_dependencies": True,
            },
            "validations": [{"task": "example", "valid": True, **cases}],
        }

    def run_check(self):
        save(self.path / "report.json", self.report)
        return check_run(self.path, self.plan, self.tasks, ["example"])

    def test_raw_controls_required(self):
        self.assertEqual(len(self.run_check()["validations"][0]["stdout"]), 2)
        (self.path / "example" / "regression" / "0" / "stdout.txt").write_text(
            "test bug ... FAILED\n"
        )
        with self.assertRaises(ValueError):
            self.run_check()

    def test_reject_failed_compilation_or_runner_drift(self):
        self.report["validations"][0]["regression"]["commands"][0]["process"][
            "exit_code"
        ] = 1
        with self.assertRaises(ValueError):
            self.run_check()
        self.report["execution"]["runner_binary_digest"] = "other"
        with self.assertRaisesRegex(ValueError, "wrong validation"):
            self.run_check()
