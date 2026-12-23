import importlib.util
import json
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

from a_campaign import rotation
from a_full_panel import admitted, command_environment, host_load
from a_panel import combine, followup, review_attempts, summary
from exercises import save
from meter import digest


def row(rep, passed, requests):
    return {
        "task": "task",
        "repetition": rep,
        "status": "passed" if passed else "failed",
        "usage": {
            "issues": [],
            "uncached": 50,
            "usd": requests / 100,
            "observed": {"requests": requests, "reasoning": None},
        },
        "patch": True,
        "delivered": passed,
        "automated": passed,
        "timeout": not passed,
        "fraction": 0.3 if passed else 1.1,
        "ms": 100 if passed else 400,
        "inspection_mutation": False,
    }


class PanelTests(unittest.TestCase):
    def test_command_probe_is_tied_to_all_registered_binaries_and_the_driver(self):
        plan = {"clients": {arm: {} for arm in self.plan["clients"]}}
        plan.update(native={"native.py": "driver"}, client_cargo_sha256="profile")
        observations = {}
        for arm in plan["clients"]:
            plan["clients"][arm] = {"sha256": arm}
            observations[arm] = {
                "binary_sha256": arm,
                "driver_sha256": "driver",
                "profile_sha256": "profile",
                "lock_sha256": "0" * 64,
                "denied_loopback_listener": True,
                "fresh_terminal": True,
                "two_tests_passed": True,
                "xcrun_warning": False,
                "dependency_reused": True,
                "local_requests": 2,
                "workspace_events": 0,
                "exit_code": 0,
            }
        self.assertEqual(command_environment(plan, None)["status"], "unverified")
        with tempfile.TemporaryDirectory() as d:
            file = Path(d) / "summary.json"

            def probe(obs):
                file.write_text(json.dumps(obs))
                return command_environment(plan, file)

            self.assertEqual(probe(observations)["status"], "checks_passed")
            for key in (
                "driver_sha256",
                "profile_sha256",
                "binary_sha256",
                "lock_sha256",
            ):
                with self.assertRaises(ValueError):
                    probe(observations | {"pi": observations["pi"] | {key: "other"}})
            del observations["orch"]["fresh_terminal"]
            observations["pi"]["fresh_terminal"] = False
            observations["opencode"]["exit_code"] = False
            result = probe(observations)
            self.assertEqual(result["status"], "failed")
            self.assertEqual(set(result["failures"]), set(plan["clients"]))

    def setUp(self):
        clients = ["orch", "pi", "opencode"]
        order = [list(x) for x in rotation(["task"], clients)]
        self.plan = {
            "clients": clients,
            "order": order,
            "usd_cap": 1,
            "max_requests": 30,
        }
        self.amendment = {"original": "frozen", "index": 13, "order": order[12:]}
        shared = {
            "measurement_complete": True,
            "versions": ["model"],
            "clients": clients,
        }
        self.original = {
            "registration": "frozen",
            "mechanical": {
                **shared,
                "attempts": {
                    a: [row(n, True, 1) for n in range(1, 6)] for a in clients
                },
            },
        }
        self.replay = {
            "replacement": {
                "mechanical": {
                    **shared,
                    "attempts": {a: [row(1, a != "orch", 2)] for a in clients},
                }
            },
            "observations": [
                {
                    "task": task,
                    "repetition": n,
                    "arm": a,
                    "verified": True,
                    "delivered": n != 5 or a != "orch",
                    "eligible_for_review": n != 5 or a != "orch",
                    "replacement": n == 5,
                }
                for task, n, a in order
            ],
            "charged_requests": 21,
            "charged_usd": 0.21,
        }

    def merge(self):
        return combine(self.plan, self.amendment, self.original, self.replay)

    def complete_receipt(self):
        original = deepcopy(self.original)
        original.update(recorded=15, requests=15, estimated_usd=0.15)
        original["mechanical"]["attempts"]["orch"][-1] = row(5, False, 1)
        original["observations"] = [
            {k: v for k, v in obs.items() if k != "replacement"}
            for obs in self.replay["observations"]
        ]
        return original

    def test_unamended_keeps_failed_delivery_and_all_charges(self):
        receipt = self.complete_receipt()
        arms, cost = admitted(self.plan, receipt, 1)
        self.assertEqual(cost, {"attempts": 15, "requests": 15, "estimated_usd": 0.15})
        self.assertEqual(arms, receipt["mechanical"]["attempts"])
        self.assertEqual(
            summary(arms["orch"], ["task"])["patch_passed_delivery_failed"], 1
        )
        for code in (0, -1, True, None):
            with self.assertRaisesRegex(ValueError, "runner exit"):
                admitted(self.plan, receipt, code)

    def test_load_includes_failures_and_every_followup_without_changing_pairs(self):
        arms, _ = admitted(self.plan, self.complete_receipt(), 1)
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for i, rows in enumerate(arms.values()):
                for row in rows:
                    rep = row["repetition"]
                    folder = root / f"jobs/client-{i}/task/attempt-{rep}"
                    (folder / "meter").mkdir(parents=True)
                    save(folder / "result.json", {"turns": [{}, {}]})
                    for n in (1, 2):
                        path = folder / "meter" / f"turn-{n}.host"
                        save(
                            path, {"cpu_count": 8, "load": [rep * n, 2, 1], "free": 10}
                        )
            stats = host_load(root, self.plan, arms)
            self.assertEqual(len(stats["samples"]), 30)
            self.assertEqual(stats["all"]["orch"]["p95"], 10)
            common = stats["common_automated_success"]["pi"]
            self.assertEqual(common["attempt_pairs"], 4)
            self.assertEqual(common["peer"]["turns"], 8)
            self.assertEqual(common["orch"]["p95"], 8)
            path.unlink()
            with self.assertRaises(FileNotFoundError):
                host_load(root, self.plan, arms)
            save(path, {"cpu_count": 4, "load": [5, 2, 1], "free": 10})
            with self.assertRaisesRegex(ValueError, "CPU"):
                host_load(root, self.plan, arms)
            path.unlink()
            save(path, {"cpu_count": 8, "load": [-5, 2, 1], "free": 10})
            with self.assertRaisesRegex(ValueError, "invalid host"):
                host_load(root, self.plan, arms)

    def test_unamended_rejects_replacements_gaps_and_wrong_charges(self):
        for key, value in (("requests", 14), ("estimated_usd", 0.14), ("recorded", 14)):
            receipt = self.complete_receipt()
            receipt[key] = value
            with self.assertRaisesRegex(ValueError, "charges"):
                admitted(self.plan, receipt, 1)
        for key in ("replacement", "eligible_for_review", "delivered", "verified"):
            receipt = self.complete_receipt()
            obs = receipt["observations"][0]
            obs[key] = not obs.get(key, False)
            with self.assertRaisesRegex(ValueError, "observation"):
                admitted(self.plan, receipt, 1)
        receipt = self.complete_receipt()
        receipt["observations"].pop()
        with self.assertRaises(ValueError):
            admitted(self.plan, receipt, 1)

    @patch("a_panel.read", return_value={"tasks": [{"id": "task"}]})
    @patch("a_panel.repair_review.packet")
    @patch("a_panel.repair_review.export")
    def test_review_uses_new_trial_and_original_repetition(self, export, packet, _):
        def mock_packet(folder, task, arm, obs):
            self.assertEqual(folder.name, f"attempt-{obs['repetition']}")
            return ({"folder": folder}, {"turns": [], "eligible_for_review": False})

        packet.side_effect = mock_packet
        replacements = {
            tuple(entry): Path("new") / entry[2] / "attempt-1"
            for entry in self.amendment["order"]
        }
        observations = self.replay["observations"]
        args = (Path("old"), self.plan, observations, replacements, Path("private"))
        review_attempts(*args)
        packets = {meta["key"]: p["folder"] for p, meta in export.call_args.args[0]}
        self.assertEqual(len(packets), 15)
        for arm in self.plan["clients"]:
            self.assertEqual(packets[f"task-5-{arm}"], Path("new") / arm / "attempt-1")
            self.assertEqual(packets[f"task-1-{arm}"].parts[0], "old")
        self.assertEqual(observations[-1]["repetition"], 5)
        observations[-1]["replacement"] = False
        with self.assertRaisesRegex(ValueError, "unverified"):
            review_attempts(*args)
        export.assert_called_once()

    def test_inferior_replacement_overrides_original_and_both_charged(self):
        snapshot = deepcopy(self.original)
        arms, costs = self.merge()
        self.assertEqual(self.original, snapshot)
        self.assertEqual(
            costs["charged"], {"attempts": 18, "requests": 21, "estimated_usd": 0.21}
        )
        self.assertEqual(costs["admitted"]["estimated_usd"], 0.18)
        self.assertEqual(costs["excluded"]["requests"], 3)
        for rows in arms.values():
            self.assertEqual([r["repetition"] for r in rows], [1, 2, 3, 4, 5])
            self.assertEqual(rows[-1]["usage"]["observed"]["requests"], 2)
        report = summary(arms["orch"], ["task"])
        self.assertEqual(report["rates"], {"pass@1": 0.8, "pass^3": 0.4, "pass@3": 1})
        self.assertEqual(report["patch_passed_delivery_failed"], 1)
        self.assertEqual(report["usd"]["per_success"], 0.015)
        self.assertEqual(report["all_attempts_ms"]["0.95"], 400)
        self.assertIsNone(report["meter"]["reasoning"])

    def test_missing_duplicate_or_changed_replacement_rejected(self):
        new = self.replay["replacement"]["mechanical"]
        saved = deepcopy(new)
        for invalid in ([], [row(1, True, 2)] * 2, [row(5, True, 2)]):
            new["attempts"]["pi"] = invalid
            with self.assertRaisesRegex(ValueError, "attempt"):
                self.merge()
        self.replay["replacement"]["mechanical"] = {**saved, "versions": ["changed"]}
        with self.assertRaisesRegex(ValueError, "identity"):
            self.merge()

    def test_divergent_delivery_and_cost_receipts_rejected(self):
        self.replay["observations"][-1]["replacement"] = False
        with self.assertRaisesRegex(ValueError, "observation"):
            self.merge()
        self.replay["observations"][-1]["replacement"] = True
        self.replay["charged_requests"] = 18
        with self.assertRaisesRegex(ValueError, "charges"):
            self.merge()
        self.replay["charged_requests"] = 21
        self.plan["usd_cap"] = 0.20
        with self.assertRaisesRegex(ValueError, "charges"):
            self.merge()

    @patch("a_panel.events", return_value=[])
    def test_continuation_uses_new_receipts_but_keeps_early_failures(self, _events):
        rows = [row(i, i != 2, 1) for i in range(1, 6)]
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            extra = root / "replacement"
            for rep in range(1, 7):
                folder = (
                    extra if rep == 6 else root / f"jobs/client-0/task/attempt-{rep}"
                )
                (folder / "meter").mkdir(parents=True)
                save(folder / "result.json", {"turns": [{}] if rep == 2 else [{}, {}]})
                if rep == 2:
                    continue
                for turn, text in enumerate(["inspect", "apply"], 1):
                    prompt = folder / f"turn-{turn}/prompt.txt"
                    prompt.parent.mkdir()
                    prompt.write_text(text)
                if rep == 5:
                    continue
                (folder / "meter/turn-2.jsonl").write_text(
                    json.dumps(
                        {
                            "index": 1,
                            "tool_bytes": 5,
                            "reserved_usd": 0,
                            "continuity": True,
                            "current_prompt": True,
                            "user_digests": [digest("inspect"), digest("apply")],
                        }
                    )
                    + "\n"
                )
            args = (
                root,
                self.plan,
                {"orch": rows},
                {"task"},
                {("task", 5, "orch"): extra},
            )
            result = followup(*args)["orch"]
            self.assertEqual(result["attempts"], 5)
            self.assertEqual(result["checked_and_linked"], 4)
            (extra / "turn-2/prompt.txt").write_text("changed")
            with self.assertRaisesRegex(ValueError, "prompt changed"):
                followup(*args)
