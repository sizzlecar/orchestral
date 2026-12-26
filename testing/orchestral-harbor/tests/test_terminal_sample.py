import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import terminal_sample as sample
from terminal_schedule import CLIENTS, REQUESTS, SLOTS, sha256


class TerminalSampleTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.parent = self.root / "prior.json"
        self.program = self.root / "client"
        self.program.write_bytes(b"new")
        self.clients = {arm: "bin-" + arm for arm in CLIENTS}
        worlds = {
            slot: {
                "name": slot,
                "clients": self.clients,
                "policy": {"network_mode": "no-network"},
                "instruction_sha256": sample.trials.digest("task"),
            }
            for slot in SLOTS
        }
        self.parent.write_text(
            json.dumps(
                {
                    "inventory": {
                        "qualification_sha256": sample.QUALIFICATION,
                        "qualified": worlds,
                    },
                    "verifier_transport": {"files": []},
                }
            )
        )
        self.snapshot = {
            "clients": {**self.clients, "orch": sha256(self.program)},
            "client_tree": "tree",
        }
        sample.trials.write(self.root / "client.json", self.snapshot)
        self.enterContext(patch.object(sample, "PARENT", sha256(self.parent)))
        self.plan = sample.bind(self.parent, self.snapshot, sha256(self.program))

    def verify(self):
        path = self.root / "plan.json"
        path.write_text(json.dumps(self.plan))
        with patch.object(sample.trials, "Task") as task:
            task.return_value.instruction = "task"
            return sample.verify(
                self.root, sha256(path), self.parent, self.program, self.root
            )

    def test_selects_one_balanced_triplet_with_original_ids(self):
        meta, positions, prompts = self.verify()
        self.assertEqual(len(prompts), 1)
        selected = [meta["order"][i] for i in positions]
        self.assertEqual(len(positions), 3)
        self.assertCountEqual([r[2] for r in selected], CLIENTS)
        self.assertEqual({(r[0], r[1]) for r in selected}, {(next(iter(prompts)), 1)})
        self.assertEqual(meta["sample"]["request_cap"], 3 * REQUESTS)

    def test_modified_registration_is_rejected_even_if_rehashed(self):
        for path, value in (
            ("positions", [0, 1, 2, 3]),
            ("request_cap", 120 * REQUESTS),
            ("parent", "other"),
        ):
            with (
                self.subTest(field=path),
                patch.dict(self.plan["sample"], {path: value}),
                self.assertRaises(ValueError),
            ):
                self.verify()
        self.plan["inventory"]["qualified"][SLOTS[0]]["policy"] = {}
        with self.assertRaises(ValueError):
            self.verify()

    def test_modified_clients_and_missing_probe_are_rejected(self):
        with self.assertRaises(FileNotFoundError):
            sample.preflight(self.root, self.plan)
        self.program.write_bytes(b"unknown")
        with self.assertRaises(ValueError):
            self.verify()
        self.snapshot["clients"]["pi"] = "unknown"
        with self.assertRaises(ValueError):
            sample.bind(self.parent, self.snapshot, self.snapshot["clients"]["orch"])
