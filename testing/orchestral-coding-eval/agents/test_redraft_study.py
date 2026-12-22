import collections
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("use the Harbor virtualenv for the live study driver")

from redraft_study import CASES, PANELS, ROSTER, manifest, schedule


class StudyTests(unittest.TestCase):
    def test_balanced_paired_design(self):
        order = list(schedule())
        self.assertEqual(len(order), 80)
        self.assertEqual(len(set(order)), 80)
        self.assertEqual(len(CASES), 4)
        for i in range(0, len(order), 4):
            block = order[i : i + 4]
            self.assertEqual(len({(case, rep) for case, rep, _ in block}), 1)
            self.assertEqual({arm for _, _, arm in block}, set(ROSTER))
        for pos in range(4):
            counts = collections.Counter(arm for _, _, arm in order[pos::4])
            self.assertEqual(counts, {arm: 5 for arm in ROSTER})
        for case in CASES.values():
            self.assertEqual(len(case["turns"]), 2)
            self.assertEqual(len(case["criteria"]), 4)

    def test_drift_or_a_second_ledger_is_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            old, new = Path(d) / "old", Path(d) / "new"
            settings = {
                "tools": {"orch": "a", "pi": "b", "opencode": "c"},
                "identities": {"orch": "a", "pi": "b", "opencode": "c"},
                "cap": 4,
                "limits": [32, 4096],
                "model": "gpt-6-luna",
            }
            old.write_text(json.dumps(settings))
            settings["identities"]["orch"] = "d"
            new.write_text(json.dumps(settings))
            self.assertEqual(manifest(old, new)["clients"]["baseline"], "a")
            for key, value in [
                ("cap", 8),
                ("limits", [12, 4096]),
                ("model", "changed"),
            ]:
                new.write_text(json.dumps({**settings, key: value}))
                with self.assertRaises(ValueError):
                    manifest(old, new)
            settings["identities"]["pi"] = "other"
            new.write_text(json.dumps(settings))
            with self.assertRaises(ValueError):
                manifest(old, new)

    def test_followup_repeats_one_original_and_registers_three_new_tasks(self):
        panel = PANELS["followup"]
        self.assertEqual(set(panel) & set(CASES), {"DX1"})
        self.assertEqual(panel["DX1"], CASES["DX1"])
        self.assertEqual(len(panel), 4)
        for key, task in panel.items():
            self.assertEqual(task["id"], key)
            self.assertEqual(len(task["turns"]), 2)
            self.assertEqual(len(task["criteria"]), 4)
            self.assertEqual(task["family"], "requirements")
        order = list(schedule(panel))
        self.assertEqual(len(set(order)), 80)
        for i in range(4):
            self.assertEqual(
                collections.Counter(arm for _, _, arm in order[i::4]),
                {arm: 5 for arm in ROSTER},
            )
