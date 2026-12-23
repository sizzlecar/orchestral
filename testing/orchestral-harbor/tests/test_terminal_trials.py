import json
import os
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import terminal_parallel as parallel
import terminal_schedule as design
import terminal_trials as runner


class TrialTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.tasks = {
            slot: {
                "name": slot,
                "clients": {a: "binary-" + a for a in design.CLIENTS},
                "image": "image",
                "instruction_sha256": "instruction",
                "test_count": 3,
                "test_digest": "tests",
                "agent_seconds": 900,
            }
            for slot in design.SLOTS
        }
        self.inventory = {"sources": design.sources(), "qualified": self.tasks}
        self.key = "b" * 64
        self.plan = design.plan(self.inventory, 8, 43200)

    def test_stop_lists_remaining_slots_without_claiming_a_final_total(self):
        with self.assertRaises(SystemExit):
            runner.stop_campaign(self.root, self.plan, self.key, 0, "budget")
        marker = json.loads((self.root / "stop.json").read_text())
        self.assertFalse(marker["metering_complete"])
        self.assertIsNone(marker["estimated_usd"])
        self.assertEqual(len(marker["missing"]), 120)
        self.assertEqual(marker["stop"]["request_starts"], 0)

    def test_balanced_five_by_three_with_no_job_reuse(self):
        order = self.plan["order"]
        self.assertEqual(
            len(
                {runner.identify(self.plan, self.key, i)[0] for i in range(len(order))}
            ),
            120,
        )
        for slot in design.SLOTS:
            for i in range(1, 6):
                self.assertCountEqual(
                    [a for s, r, a in order if s == slot and r == i], design.CLIENTS
                )
        for offset in range(3):
            self.assertCountEqual(
                Counter(a for _, _, a in order[offset::3]).values(), [13, 13, 14]
            )
        for invalid in [-1, 120]:
            with self.assertRaises(ValueError):
                runner.identify(self.plan, self.key, invalid)

    def test_missing_or_unapproved_replacement_and_drift_block_plan(self):
        self.tasks["git-multibranch"]["name"] = "nginx-request-logging"
        design.validate(self.plan)
        for bad in ["sqlite-with-gcov", design.SLOTS[0]]:
            self.tasks["git-multibranch"]["name"] = bad
            with self.assertRaises(ValueError):
                design.validate(self.plan)
        del self.tasks["git-multibranch"]
        with self.assertRaises(ValueError):
            design.validate(self.plan)

    def test_reject_plan_and_distribution_mutation(self):
        path = self.root / "plan.json"
        runner.write(path, self.plan)
        key = design.sha256(path)
        runner.read_plan(path, key)
        with self.assertRaises(FileExistsError):
            runner.write(path, self.plan)
        path.write_text(path.read_text() + " ")
        with self.assertRaises(ValueError):
            runner.read_plan(path, key)
        for change in [
            {"wall_seconds": 0},
            {"usd_cap": float("nan")},
            {"limits": [100, 8192]},
            {"order": self.plan["order"][::-1]},
        ]:
            with self.assertRaises(ValueError):
                design.validate({**self.plan, **change})
        folder = self.root / "bundle"
        folder.mkdir()
        binary = folder / "bin"
        binary.write_text("version1")
        first = design.fingerprint(folder)
        binary.write_text("version2")
        self.assertNotEqual(first, design.fingerprint(folder))
        (folder / "escape").symlink_to(path)
        with self.assertRaisesRegex(ValueError, "external"):
            design.fingerprint(folder)

    def test_positive_reward_requires_exact_test_set(self):
        data = {"verifier_result": {"rewards": {"reward": 1.0}}}
        with (
            patch.object(
                runner,
                "verifier_evidence",
                return_value={"tests": 3, "identities": "wrong"},
            ),
            self.assertRaisesRegex(ValueError, "missing"),
        ):
            runner.check_verifier(
                data, self.root / "result.json", self.tasks[design.SLOTS[0]]
            )

    def add_result(self, index, code=0, provider=None):
        job, _, arm = runner.identify(self.plan, self.key, index)
        folder = self.root / job
        folder.mkdir()
        result = {
            "order": self.plan["order"][index],
            "index": index,
            "plan": self.key,
            "job": job,
            "receipt": "receipt-" + job,
            "version": arm,
            "metadata": {
                "client": arm,
                "image": "image",
                "instruction_sha256": "instruction",
                "binary_sha256": "binary-" + arm,
                "elapsed_ms": 100,
                "exit_code": code,
            },
            "visible_answer": "text",
            "harbor_exit": 0,
            "exception": None,
            "reward": {"reward": 1.0},
            "tests": {"tests": 3, "identities": "tests"},
        }
        runner.write(folder / "result.json", result)
        usage = {
            "input_tokens": 2,
            "output_tokens": 3,
            "input_tokens_details": {"cached_tokens": 1},
        }
        amount = runner.quote(design.MODEL, usage)
        row = {
            "id": job,
            "index": 1,
            "current_prompt": True,
            "provider_request_id": provider or job,
            "model": design.MODEL,
            "requested_model": design.MODEL,
            "response_id": "r-" + job,
            "rates": runner.PRICES[design.MODEL],
            "usage": usage,
            "estimated_usd": amount,
            "reserved_usd": 0.04,
            "delivered": True,
        }
        (folder / "meter.starts").write_text(json.dumps({"id": job, "index": 1}))
        (folder / "meter.jsonl").write_text(json.dumps(row))
        with (self.root / "ledger.jsonl").open("a") as ledger:
            for phase, usd in [("reserve", 0.04), ("settle", amount)]:
                print(json.dumps({"id": job, "phase": phase, "usd": usd}), file=ledger)
        return folder

    def test_quoted_argv_requires_exact_first_message_and_original_prompt(self):
        prompt = 'Compare "a" with \\b.\n'
        task = {"instruction_sha256": runner.digest(prompt)}
        expected = runner.digest('"Compare \\"a\\" with \\b.\n"')
        call = {"current_prompt": False, "user_digests": [expected]}
        self.assertTrue(runner.matches_prompt("opencode", task, [call], prompt))
        for arm in ("pi", "orch"):
            self.assertFalse(runner.matches_prompt(arm, task, [call], prompt))
        for bad in (None, prompt.strip(), prompt.upper()):
            self.assertFalse(runner.matches_prompt("opencode", task, [call], bad))
        for wrong in ([], ["different"], [expected, expected]):
            first = dict(call, user_digests=wrong)
            self.assertFalse(
                runner.matches_prompt("opencode", task, [first, call], prompt)
            )

    def test_noncontiguous_replacements_retain_real_positions_and_charges(self):
        order = parallel.layout(self.plan, self.key, 3)
        order["serial"] = 0
        runner.write(self.root / "handoff.json", order)
        positions = [3, 4, 5, 27, 28, 29]
        for i in positions:
            folder = self.add_result(i)
            runner.write(
                folder / "window.json",
                {
                    "index": i,
                    "plan": self.key,
                    "start_ns": 3 * i,
                    "end_ns": 3 * i + 1,
                },
            )
        result = parallel.audit(
            self.root, self.plan, self.key, order, positions=positions
        )
        self.assertEqual(
            [r["order"] for r in result["trials"]],
            [self.plan["order"][i] for i in positions],
        )
        for wrong in (positions[:-1], positions[::-1], positions + [29]):
            with self.assertRaises(ValueError):
                parallel.audit(self.root, self.plan, self.key, order, positions=wrong)

    def test_task_workers_keep_rotations_and_reconcile_actual_interleaving(self):
        record = parallel.layout(self.plan, self.key, 3)
        with self.assertRaises(ValueError):
            parallel.layout(self.plan, self.key, 2)
        self.assertEqual(len(record["lanes"]), 8)
        self.assertEqual([len(lane) for lane in record["lanes"]], [15] * 8)
        # Exercise the complete parallel audit using fresh local fixture receipts.
        record["serial"] = 0
        runner.write(self.root / "handoff.json", record)
        for lane in reversed(record["lanes"]):
            for i in lane:
                folder = self.add_result(i)
                runner.write(
                    folder / "window.json",
                    {
                        "index": i,
                        "plan": self.key,
                        "start_ns": i * 3,
                        "end_ns": i * 3 + 1,
                    },
                )
                self.assertGreater(parallel.check_charges(folder, 8), 0)
        ledger = self.root / "ledger.jsonl"
        original = ledger.read_bytes()
        result = parallel.audit(self.root, self.plan, self.key, record)
        self.assertEqual(result["requests"], 120)
        self.assertEqual(result["ledger_sha256"], runner.sha256(ledger))
        self.assertEqual(original, ledger.read_bytes())
        ledger.write_bytes(original.split(b"\n", 1)[1])
        with self.assertRaises(ValueError):
            parallel.audit(self.root, self.plan, self.key, record)

    def test_settlement_checks_existing_receipts_and_never_replaces_them(self):
        import terminal_incidents

        self.plan["order"] = self.plan["order"][:6]
        plan = self.root / "plan.json"
        runner.write(plan, self.plan)
        self.key = runner.sha256(plan)
        record = {**parallel.layout(self.plan, self.key, 3), "time": 2}
        runner.write(self.root / "handoff.json", record)
        runner.write(self.root / "start.json", {"time": 1, "sha256": self.key})
        runner.write(
            self.root / "parallel.json",
            {
                "handoff": runner.sha256(self.root / "handoff.json"),
                "deadline": 1 + self.plan["wall_seconds"],
            },
        )
        jobs = [self.add_result(i) for i in range(6)]
        receipts = [{"receipt": job.name} for job in jobs]
        for folder, receipt in zip(jobs[:3], receipts[:3], strict=True):
            runner.write(folder / "checked.json", receipt)
        result = {
            "trials": receipts,
            "requests": 6,
            "estimated_usd": 0.1,
            "ledger_sha256": "digest",
        }
        args = self.root, self.key, self.root, self.root, plan
        with (
            patch.object(terminal_incidents, "affected", return_value=[0, 1, 2]),
            patch.object(parallel, "locked_prompts", return_value={}),
            patch.object(parallel, "audit", return_value=result),
        ):
            summary = self.root / "summary.json"
            dry = parallel.settle_existing(*args)
            self.assertFalse(summary.exists())
            self.assertEqual(dry, parallel.settle_existing(*args, save=True))
            self.assertEqual(parallel.read(summary), result)
            self.assertEqual(dry, parallel.settle_existing(*args, save=True))
            modified = jobs[4] / "checked.json"
            modified.write_text("{}")
            with self.assertRaisesRegex(ValueError, "changed trial receipt"):
                parallel.settle_existing(*args, save=True)
            self.assertEqual(modified.read_text(), "{}")

    def test_restart_requires_an_idle_remote_no_unmatched_calls_and_an_empty_slot(self):
        # Slots from different queues can be complete in different orders.
        self.plan = json.loads(json.dumps(self.plan))
        record = {**parallel.layout(self.plan, self.key, 3), "time": 3}
        runner.write(self.root / "plan.json", self.plan)
        runner.write(self.root / "handoff.json", record)
        runner.write(self.root / "start.json", {"time": 1, "sha256": self.key})
        deadline = 1 + self.plan["wall_seconds"]
        runner.write(
            self.root / "parallel.json",
            {
                "deadline": deadline,
                "handoff": runner.sha256(self.root / "handoff.json"),
            },
        )
        jobs = {}
        for i in [0, 1, 2, 6, 3]:
            folder = self.add_result(i)
            jobs[folder.name] = "receipt-" + folder.name
            if i < 3:
                runner.write(folder / "checked.json", {"receipt": jobs[folder.name]})
                os.utime(folder / "meter.starts", (i * 2 + 1, i * 2 + 1))
                os.utime(folder / "checked.json", (i * 2 + 2, i * 2 + 2))
            else:
                runner.write(
                    folder / "window.json",
                    {
                        "plan": self.key,
                        "index": i,
                        "start_ns": 10**10,
                        "end_ns": 10**11,
                    },
                )
        next_path = self.root / runner.identify(self.plan, self.key, 4)[0]
        next_path.mkdir()
        remote = {"plan": self.key, "open": [], "receipts": jobs}

        def resume():
            return parallel.checkpoint(self.root, self.plan, self.key, record, remote)

        self.assertEqual(resume(), (deadline, {0, 1, 2, 3, 6}, {4}))
        remote["open"].append("live.sock")
        with self.assertRaisesRegex(ValueError, "active"):
            resume()
        remote["open"].clear()
        jobs[next_path.name] = "already launched"
        with self.assertRaisesRegex(ValueError, "receipt"):
            resume()
        del jobs[next_path.name]
        (next_path / "meter.starts").touch()
        with self.assertRaisesRegex(ValueError, "partially"):
            resume()
        (next_path / "meter.starts").unlink()
        with (self.root / "ledger.jsonl").open("a") as f:
            print(
                json.dumps({"id": "unmatched", "phase": "reserve", "usd": 0.04}), file=f
            )
        with self.assertRaises(ValueError):
            resume()

    def test_exit_and_verification_are_separate_even_with_full_reward(self):
        self.add_result(0)
        self.add_result(1, code=3)
        summary = runner.reconcile(self.root, self.plan, self.key, 2)
        self.assertEqual(
            [
                (t["delivery"], t["verification"], t["review"])
                for t in summary["trials"]
            ],
            [(True, True, "pending"), (False, True, "pending")],
        )
        self.assertGreater(summary["estimated_usd"], 0)
        (self.root / "ledger.jsonl").write_text("")
        with self.assertRaisesRegex(ValueError, "ledger size"):
            runner.reconcile(self.root, self.plan, self.key, 2)

    def test_reject_repeated_provider_id_and_missing_remote_calls(self):
        trial = self.add_result(0, provider="duplicate")
        self.add_result(1, provider="duplicate")
        with self.assertRaisesRegex(ValueError, "provider"):
            runner.reconcile(self.root, self.plan, self.key, 2)
        (trial / "meter.starts").unlink()
        with self.assertRaisesRegex(ValueError, "unmatched"):
            runner.reconcile(self.root, self.plan, self.key, 2)

    def test_zero_elapsed_time_is_not_proof_of_delivery(self):
        folder = self.add_result(0)
        path = folder / "result.json"
        row = json.loads(path.read_text())
        row["metadata"]["elapsed_ms"] = 0
        path.write_text(json.dumps(row))
        summary = runner.reconcile(self.root, self.plan, self.key, 1)
        self.assertFalse(summary["trials"][0]["delivery"])
        self.assertTrue(summary["trials"][0]["verification"])

    def test_terminal_summary_preserves_token_breakdown_even_on_failure(self):
        self.add_result(0, code=1)
        trial = runner.reconcile(self.root, self.plan, self.key, 1)["trials"][0]
        self.assertEqual(trial["usage"]["uncached"], 1)
        self.assertEqual(trial["usage"]["observed"]["first_uncached"], 1)
        self.assertEqual(trial["usage"]["observed"]["output"], 3)
        self.assertIsNone(trial["usage"]["observed"]["reasoning"])
        self.assertEqual(trial["usage"]["usd"], trial["estimated_usd"])
