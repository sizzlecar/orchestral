import json
import tempfile
import unittest
from pathlib import Path

from a_receipts import stopped, turn_delivered, validate_checks, wait_trace


class RepairEvidenceTest(unittest.TestCase):
    def test_infrastructure_error_is_not_one_completed_attempt(self):
        plan = {
            "clients": {"orch": {}, "pi": {}},
            "order": [["repair", 1, "orch"], ["repair", 1, "pi"]],
            "usd_cap": 1,
        }
        attempt = self.root / "client-0/repair/attempt-1"
        attempt.mkdir(parents=True)
        (attempt / "result.json").write_text(
            json.dumps({"status": "infrastructure_error"})
        )
        (self.root / "stopped.json").write_text(json.dumps({"completed_attempts": 1}))
        result = stopped(self.root, plan, self.root / "ledger.jsonl")
        self.assertEqual(result["stop"]["completed"], 0)
        self.assertEqual(result["missing"], plan["order"])
        self.assertIsNone(result["estimated_usd"])
        (attempt / "meter").mkdir()
        (attempt / "meter/turn-1.starts").write_text('{"index":1,"id":"pending"}\n')
        unfinished = stopped(self.root, plan, self.root / "ledger.jsonl")
        self.assertEqual(unfinished["stop"]["interrupted_request_starts"], 1)
        self.assertIsNone(unfinished["stop"]["settled_usd_before_stop"])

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

    def test_short_wait_streak_stops_at_process_exit_or_a_new_run(self):
        def step(run="run", delay=1000, live=True, chars=""):
            return {
                "run_id": run,
                "payload": {
                    "type": "tool_exchange_committed",
                    "assistant": {
                        "content": [
                            {
                                "call_id": "id",
                                "name": "write_stdin",
                                "arguments": {
                                    "session_id": 3,
                                    "yield_time_ms": delay,
                                    "wait_mode": "completion",
                                    "chars": chars,
                                },
                            }
                        ]
                    },
                    "tool": {
                        "content": [
                            {
                                "call_id": "id",
                                "is_error": False,
                                "result": {"session_id": 3, "alive": live},
                            }
                        ]
                    },
                },
            }

        records = [
            step(),
            step(live=False),
            step(),
            step(run="other"),
            step(),
            step(delay=60000),
            step(),
            step(chars="y"),
            step(),
        ]
        self.assertEqual(
            wait_trace(records),
            {
                "completed_wait_calls": 8,
                "longest_consecutive_one_second_or_less": 2,
                "wait_only_exchanges": 8,
                "launches": 0,
                "running_after_launch": 0,
            },
        )
        mixed = step()
        mixed["payload"]["assistant"]["content"].append(
            {"call_id": "b", "name": "exec_command", "arguments": {"cmd": "build"}}
        )
        mixed["payload"]["tool"]["content"].append(
            {
                "call_id": "b",
                "is_error": False,
                "result": {"alive": True, "session_id": 4},
            }
        )
        mixed["payload"]["assistant"]["content"].append(
            {"call_id": "c", "name": "exec_command", "arguments": {"cmd": "inspect"}}
        )
        mixed["payload"]["tool"]["content"].append(
            {"call_id": "c", "is_error": False, "result": {"exit_code": 0}}
        )
        trace = wait_trace([mixed])
        self.assertEqual(
            (
                trace["wait_only_exchanges"],
                trace["launches"],
                trace["running_after_launch"],
            ),
            (0, 2, 1),
        )
