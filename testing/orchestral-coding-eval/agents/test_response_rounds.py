import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

from a_replacement import DISK_FAILURE, attempt_dir
from action_trace import Action
from exercises import sha
from greenfield_suffix import balance, metrics
from response_rounds import matched, phase, processes, selected_tasks


class RequestEvidence(unittest.TestCase):
    def test_defers_all_repetitions_only_for_the_proven_rotation(self):
        clients = ["pi", "orch", "opencode"]
        order = [["y", 3, c] for c in clients]
        plan = {"clients": clients, "order": order, "tasks": ["x", "y", "z"]}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            incident = root / "incident.json"
            receipts = []
            for step in order:
                folder = attempt_dir(root, plan, step)
                folder.mkdir(parents=True)
                result = folder / "result.json"
                result.write_text(
                    json.dumps(
                        {
                            "status": "verification_failed",
                            "verification": {
                                "passed": False,
                                "commands": [{"process": {"exit_code": 101}}],
                            },
                        }
                    )
                )
                receipts.append(sha(result))
            log = attempt_dir(root, plan, order[1]) / "verification/0/stderr.txt"
            log.parent.mkdir(parents=True)
            log.write_text(DISK_FAILURE + "\n")
            incident.write_text(
                json.dumps(
                    {
                        "original": "locked",
                        "order": order,
                        "index": 1,
                        "original_results": receipts,
                        "evidence": sha(log),
                    }
                )
            )
            self.assertEqual(selected_tasks(root, plan, "locked", 2, None), ["x", "y"])
            self.assertEqual(
                selected_tasks(root, plan, "locked", 2, incident), ["x", "z"]
            )
            with self.assertRaises(ValueError):
                selected_tasks(root, plan, "other", 2, incident)
            result.write_text("{}")
            with self.assertRaises(ValueError):
                selected_tasks(root, plan, "locked", 2, incident)

    def test_unsettled_charge_keeps_delivery_and_voids_only_affected_cost_comparisons(
        self,
    ):
        rows = {}
        for arm, amount in (("orch", 1), ("baseline", 2), ("pi", 1), ("opencode", 3)):
            for rep in range(1, 6):
                rows["task", rep, arm] = {
                    "usd": amount,
                    "passed": True,
                    "behavior": True,
                    "ms": 100 * amount,
                    "rejected": 0,
                }
        rows["task", 1, "opencode"].update(usd=None, passed=False)
        rows["task", 2, "baseline"].update(passed=False)
        result = metrics(rows, ["task"], {"draws": 10, "seed": 6})
        peer = result["opencode"]
        self.assertEqual(peer["behavior"], 5)
        self.assertEqual(peer["delivered_and_checked"], 4)
        self.assertIsNone(peer["usd"])
        self.assertIsNone(peer["orch_vs_arm"]["cost_ratio"])
        self.assertIsNone(peer["orch_vs_arm"]["cost_ratio_95"])
        comparison = result["baseline"]["orch_vs_arm"]
        self.assertEqual(comparison["common"], 4)
        self.assertEqual(comparison["cost_ratio"], 0.4)
        self.assertEqual(comparison["cost_ratio_95"], [0.4, 0.4])
        self.assertEqual(comparison["p50_ratio"], 0.5)
        self.assertFalse(comparison["sufficient_latency"])

    def test_only_pure_empty_polls_count(self):
        empty = Action("write_stdin", {"session_id": 7}, 1, 1)
        active = Action("write_stdin", {"session_id": 7, "chars": "y"}, 1, 1)
        edit = Action("file_edit", {}, 1, 1)
        self.assertEqual(phase([empty, empty]), "poll_only")
        self.assertEqual(phase([]), "without_tools")
        self.assertEqual(phase([empty, active]), "other")
        self.assertEqual(phase([empty, edit]), "with_edit")

    def test_calls_must_match_each_request_without_dropping_failed_actions(self):
        calls = [{"calls": ["edit"], "reserved_usd": 1}, {"rejected": "request cap"}]
        actions = [Action("edit", {}, 1, 1, error=True)]
        self.assertEqual([p for p, _, _ in matched(calls, actions)], ["with_edit"])
        for bad in (
            [],
            actions * 2,
            [Action("read", {}, 1, 1)],
            [Action("edit", {}, 1)],
        ):
            with self.assertRaises(ValueError):
                list(matched(calls, bad))

    def test_exit_is_not_assumed_when_process_is_still_live(self):
        launch = Action(
            "exec_command",
            {"cmd": "cargo test", "yield_time_ms": 1000},
            1,
            1,
            {"alive": True, "session_id": 9},
        )
        poll = Action(
            "write_stdin",
            {"session_id": 9, "chars": ""},
            2,
            2,
            {"alive": True, "session_id": 9},
        )
        exit_action = Action("write_stdin", {"session_id": 9}, 3, 3, {"exit_code": 1})
        counts = processes([launch, poll])
        self.assertEqual(counts["no_terminal_observation"], 1)
        self.assertEqual(counts["exit_on_poll"], 0)
        counts = processes([launch, poll, exit_action])
        self.assertEqual(counts["empty_polls"], 2)
        self.assertEqual(counts["exit_on_poll"], 1)
        self.assertEqual(counts["nonzero_on_poll"], 1)
        with self.assertRaises(ValueError):
            processes([poll])

    def test_missing_charge_is_kept_unknown_without_freeing_reserved_budget(self):
        requests = [
            {
                "id": "a",
                "provider_request_id": "1",
                "reserved_usd": 1,
                "estimated_usd": 0.5,
            },
            {
                "id": "b",
                "rejected": "TimeoutError",
                "reserved_usd": 0.25,
                "delivered": False,
                "ms": 90100,
            },
        ]
        events = [
            {"id": "a", "phase": "reserve", "usd": 1},
            {"id": "a", "phase": "settle", "usd": 0.5},
            {"id": "b", "phase": "reserve", "usd": 0.25},
        ]
        out = balance(requests, events, 2, "b")
        self.assertIsNone(out["total_usd"])
        self.assertEqual(out["settled_usd"], 0.5)
        with self.assertRaises(ValueError):
            balance(requests, events, 1.1, "b")
        with self.assertRaises(ValueError):
            balance(
                requests, events + [{"id": "b", "phase": "settle", "usd": 0}], 2, "b"
            )
        with self.assertRaises(ValueError):
            balance([requests[0], dict(requests[1], http_status=500)], events, 2, "b")
