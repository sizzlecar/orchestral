"""Exercise the real registration and stop path without invoking a client."""

import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import patch

from a_campaign import CLIENTS, MODEL, design
from exercise_receipts import collect
from exercise_stage import Stop
from exercises import main, save, sha
from review_packets import entries


class RegistrationTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.umask, os.umask(0o077))
        self.root = Path(tmp.name)
        self.program = self.root / "client"
        self.program.write_bytes(b"placeholder")
        settings = {
            "tools": dict.fromkeys(CLIENTS, str(self.program)),
            "identities": {k: {"sha256": sha(self.program)} for k in CLIENTS},
            "model": MODEL,
        }
        for n, cost, out in ((12, 5, 2048), (32, 35, 4096), (96, 35, 4096)):
            save(self.root / f"{n}.json", dict(settings, cap=cost, limits=[n, out]))
        self.a = self.root / "a.json"
        save(self.a, design(self.program, self.root / "12.json", None))
        self.plan = self.root / "registration" / "plan.json"
        self.args = [
            "--stage-a",
            str(self.a),
            "--settings",
            str(self.root / "32.json"),
            "--long-settings",
            str(self.root / "96.json"),
            "--metered-stage-seconds",
            "345600",
            "--repetitions",
            "5",
        ]
        for i in range(1, 21):
            self.args.extend(["--task", f"D{i:02d}"])
        self.launch = self.enterContext(
            patch("exercises.attempt", side_effect=Stop("before native client"))
        )
        self.invoke("registration", "--register")
        self.launch.assert_not_called()

    def invoke(self, name, *options):
        args = ["exercises", str(self.root / name), *options, *self.args]
        with patch.object(sys, "argv", args), patch.object(sys, "platform", "darwin"):
            main()

    def live(self, name):
        self.invoke(name, "--live", "--registered", str(self.plan))

    def test_exact_match_reaches_first_attempt_and_stopped_receipts_stay_incomplete(
        self,
    ):
        with self.assertRaisesRegex(SystemExit, "before native client"):
            self.live("trial")
        self.launch.assert_called_once()
        root = self.root / "trial"
        result = collect(root, registered=self.plan)
        self.assertFalse(result["metering_complete"])
        self.assertEqual(len(result["missing"]), 300)
        self.assertEqual(result["recorded"], 0)
        with self.assertRaisesRegex(ValueError, "incomplete receipts"):
            entries(root, self.plan)
        with self.assertRaisesRegex(ValueError, "original registered"):
            collect(root)
        (root / "config-96.yaml").write_text("different")
        with self.assertRaisesRegex(ValueError, "changed stage"):
            collect(root, registered=self.plan)

    def test_order_cap_or_source_drift_cannot_issue_a_request(self):
        original = self.plan.read_bytes()
        for key in ("order", "cap", "fixture", "source"):
            data = json.loads(original)
            campaign = data["campaign"]
            if key == "order":
                data["order"].reverse()
            elif key == "cap":
                campaign["usd_cap"] += 1
            elif key == "fixture":
                campaign["fixtures"]["fixtures/page.py"] = "changed"
            else:
                campaign["contract"]["sources"]["native.py"] = "changed"
            save(self.plan, data)
            with (
                self.subTest(key=key),
                self.assertRaisesRegex(ValueError, "preregistered"),
            ):
                self.live(key)
        self.launch.assert_not_called()
        self.assertFalse((self.root / "ledger.jsonl").exists())

    def test_different_stage_a_client_or_executable_refused(self):
        old = self.a.read_bytes()
        data = json.loads(old)
        data["clients"]["pi"]["sha256"] = "changed"
        save(self.a, data)
        with self.assertRaisesRegex(ValueError, "stage A roster"):
            self.live("other")
        self.a.write_bytes(old)
        self.program.write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "executable"):
            self.live("changed")
        self.launch.assert_not_called()

    def test_full_run_requires_registration_and_prespecified_duration(self):
        binding, self.args = self.args[:2], self.args[2:]
        with redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit):
            self.invoke("trial", "--live")
        self.assertIn("full stage requires", err.getvalue())
        self.args = binding + self.args
        self.args[self.args.index("345600")] = "999999"
        with redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit):
            self.live("over")
        self.assertIn("unexpected stage roster or limits", err.getvalue())
        self.launch.assert_not_called()
