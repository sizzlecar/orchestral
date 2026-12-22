import tempfile
import unittest
from pathlib import Path

from a_receipts import turn_delivered, validate_checks


class RepairEvidenceTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.folder = self.root / "0"
        self.folder.mkdir()
        self.stdout = self.folder / "stdout.txt"
        self.process = {
            "exit_code": 0,
            "output_limit": False,
            "timed_out": False,
            "elapsed_ms": 165000,
        }
        self.check = {"fail_to_pass": ["fix"], "pass_to_pass": ["preserve"]}
        self.task = {"checks": [self.check]}
        self.row = dict(
            self.check, process=self.process, missing_tests=[], failed_tests=[]
        )
        self.result = {"commands": [self.row], "passed": True}
        self.stdout.write_text("test fix ... ok\ntest preserve ... ok\n")

    def test_reject_zero_checks_or_dropped_protections_even_when_process_says_passed(
        self,
    ):
        self.assertTrue(validate_checks(self.task, self.result, self.root))
        for log in (
            "running 0 tests\n",
            "test fix ... ok\n",
            "test fix ... ignored\ntest preserve ... ok\n",
        ):
            self.stdout.write_text(log)
            with self.assertRaises(ValueError):
                validate_checks(self.task, self.result, self.root)

    def test_injected_failure_must_match_named_assertion(self):
        self.stdout.write_text("test fix ... FAILED\ntest preserve ... ok\n")
        self.process["exit_code"] = 101
        self.row.update(missing_tests=["fix"], failed_tests=["fix"])
        self.result["passed"] = False
        self.assertTrue(validate_checks(self.task, self.result, self.root, seeded=True))
        self.process["exit_code"] = 1
        self.assertFalse(
            validate_checks(self.task, self.result, self.root, seeded=True)
        )
        self.stdout.write_text("error: could not compile\n")
        with self.assertRaises(ValueError):
            validate_checks(self.task, self.result, self.root, seeded=True)

    def test_independent_patch_and_budgeted_delivery_are_separate(self):
        calls = [{"delivered": True}]
        self.assertTrue(turn_delivered("orch", self.process, calls, self.folder, 165))
        self.process["elapsed_ms"] += 1
        self.assertFalse(turn_delivered("orch", self.process, calls, self.folder, 165))
        self.process["elapsed_ms"] = 200
        self.assertFalse(
            turn_delivered(
                "orch",
                self.process,
                calls + [{"rejected": "request cap"}],
                self.folder,
                165,
            )
        )
        self.stdout.write_text(" ")
        self.assertFalse(turn_delivered("orch", self.process, calls, self.folder, 165))
