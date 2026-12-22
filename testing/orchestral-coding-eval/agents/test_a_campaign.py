import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from a_campaign import CLIENTS, MODEL, design, run, sha


class ACampaignTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.runner = self.root / "runner"
        self.runner.write_bytes(b"program")
        self.current = self.root / "new.json"
        self.old = self.root / "old.json"
        self.opts = {
            "tools": dict.fromkeys(CLIENTS, str(self.runner)),
            "identities": {arm: {"sha256": sha(self.runner)} for arm in CLIENTS},
            "limits": [12, 2048],
            "cap": 2,
            "model": MODEL,
        }
        self.current.write_text(json.dumps(self.opts))
        exe = self.root / "before"
        exe.write_bytes(b"old")
        self.opts["tools"]["orch"] = str(exe)
        self.opts["identities"]["orch"] = {"sha256": sha(exe)}
        self.old.write_text(json.dumps(self.opts))

    def test_development_and_stage_use_separate_fixed_schedules(self):
        plan = design(self.runner, self.current, self.old)
        self.assertEqual(
            (len(plan["order"]), plan["turns"], plan["max_requests"]), (80, 100, 1200)
        )
        starts = [arm for _, _, arm in plan["order"][::4]]
        self.assertEqual(
            {arm: starts.count(arm) for arm in set(starts)},
            dict.fromkeys(plan["clients"], 5),
        )
        self.current.write_text(json.dumps(dict(self.opts, cap=5)))
        full = design(self.runner, self.current, None)
        self.assertEqual(
            (len(full["order"]), full["turns"], full["max_requests"]), (300, 330, 3960)
        )
        self.assertEqual(full["wall_seconds"], 36 * 3600)

    def test_no_calls_after_drift_or_on_reusing_a_ledger(self):
        plan = design(self.runner, self.current, self.old)
        live = self.root / "registration"
        live.write_text(json.dumps(plan))
        args = SimpleNamespace(
            runner=self.runner,
            settings=self.current,
            baseline=self.old,
            launch=False,
            live=live,
            output=self.root / "study",
        )
        with patch("a_campaign.subprocess.run") as launch:
            (self.root / "ledger.jsonl").touch()
            with self.assertRaisesRegex(ValueError, "ledger"):
                run(args)
            self.runner.write_bytes(b"different")
            with self.assertRaisesRegex(ValueError, "binary"):
                run(args)
            launch.assert_not_called()

    def test_foreground_launch_is_a_separate_preregistered_rotation(self):
        plan = design(self.runner, self.current, self.old, launch=True)
        self.assertEqual(
            (len(plan["order"]), plan["turns"], plan["max_requests"]), (80, 80, 960)
        )
        first = design(self.runner, self.current, self.old)
        self.assertEqual(
            set(plan["tasks"]) & set(first["tasks"]), {"patch-final-newline"}
        )
        self.assertEqual(plan["cost_ratio_max"], 0.9)
        self.assertEqual(plan["p50_ratio_max"], 1.05)
        self.assertIn("cost", plan["primary"])
        self.assertEqual(plan["usd_cap"], first["usd_cap"])
        with self.assertRaisesRegex(ValueError, "baseline"):
            design(self.runner, self.current, None, launch=True)

    def test_no_separate_budget_for_the_old_client(self):
        self.opts["cap"] = 5
        self.old.write_text(json.dumps(self.opts))
        with self.assertRaisesRegex(ValueError, "ledger"):
            design(self.runner, self.current, self.old)
