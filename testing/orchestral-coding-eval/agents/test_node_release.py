import itertools
import unittest
from pathlib import Path

import node_delivery
from exercise_receipts import read
from exercises import HERE, sha


class NodeReleaseTest(unittest.TestCase):
    def test_bound_observations_and_effects(self):
        reports = HERE.parent / "reports"
        data = read(reports / "2026-12-26-node-release.json")
        prior = read(reports / "2026-12-26-stdlib-imports.json")["archive"]
        obs = data["checks"]
        self.assertEqual(
            obs["cli"],
            [prior["executable_sha256"], data["archive"]["executable_sha256"]],
        )
        self.assertEqual(obs["driver"], sha(Path(node_delivery.__file__)))
        for name, digest in (obs["helpers"] | data["drivers"]).items():
            self.assertEqual(sha(HERE / name), digest)
        expected = set(itertools.product(("tap", "spec"), node_delivery.CASES))
        for r in obs["rows"]:
            expected.remove((r["reporter"], r["case"]))
            positive = r["case"] in {"pass", "mixed_positive", "name_contains_skip"}
            self.assertEqual(positive, r["positive"])
            for arm in ("control", "candidate"):
                v = r[arm]
                self.assertEqual(v["command_exit"], 0)
                self.assertEqual(v["executed"], ["positive"] if positive else [])
                blocked = arm == "candidate" and not positive
                self.assertEqual(
                    (v["exit"], v["empty"], bool(v["notice"]), v["delivered"]),
                    (int(blocked), blocked, blocked, not blocked),
                )
        self.assertFalse(expected)
        self.assertEqual(
            set(data["controls"]),
            {"rust_plain", "rust_mixed", "python_plain", "python_mixed"},
        )
        for k, r in data["controls"].items():
            self.assertEqual(r["delivered"], k.endswith("_mixed"))
            self.assertEqual(r["empty"], not r["delivered"])
        cases = set(itertools.product([True, False], repeat=2))
        for r in data["upgrade_from_prior_candidate"]:
            cases.remove((r["verification"], r["interrupted"]))
            self.assertEqual(
                r["restored_with_prior"], r["verification"] and r["interrupted"]
            )
            self.assertEqual((r["executions"], r["exit"]), (1, 0))
        self.assertFalse(cases)
