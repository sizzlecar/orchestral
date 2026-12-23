import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

from a_campaign import MODEL, rotation
from a_replacement import DISK_FAILURE, group, proof, remaining


class ReplacementTests(unittest.TestCase):
    def test_selects_whole_original_rotation_in_order(self):
        plan = {"order": rotation(["x", "y"], ["orch", "pi", "opencode"])}
        expected = plan["order"][18:21]
        for i in range(18, 21):
            self.assertEqual(group(plan, i), expected)
        for index in (-1, len(plan["order"])):
            with self.assertRaises(ValueError):
                group(plan, index)
        plan["order"][20][2] = plan["order"][19][2]
        with self.assertRaises(ValueError):
            group(plan, 18)

    def test_only_independent_compiler_output_is_sufficient(self):
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            f = d / "verification/0/stderr.txt"
            f.parent.mkdir(parents=True)
            data = {
                "status": "verification_failed",
                "verification": {
                    "passed": False,
                    "commands": [{"process": {"exit_code": 101}}],
                },
            }
            (d / "result.json").write_text(json.dumps(data))
            f.write_text("No space left on device\n")
            with self.assertRaises(ValueError):
                proof(d)
            f.write_text(DISK_FAILURE + "\n")
            self.assertEqual(len(proof(d)), 64)
            data["verification"]["commands"][0]["process"]["exit_code"] = 0
            (d / "result.json").write_text(json.dumps(data))
            with self.assertRaises(ValueError):
                proof(d)

    def test_original_exposure_and_clock_cannot_be_reset(self):
        plan = {
            "order": [1, 2, 3],
            "model": MODEL,
            "limits": [165, 12, 2048],
            "wall_seconds": 3600,
            "max_requests": 120,
            "usd_cap": 5,
        }
        record = {"started": 10, "isolated": {"turns": 3, "max_requests": 36}}
        report = {"recorded": 3, "requests": 22, "estimated_usd": 0.3}
        self.assertEqual(remaining(plan, record, report, 10, 210), 3400)
        for start, now, change in (
            (11, 210, {}),
            (10, 3500, {}),
            (10, 210, {"recorded": 2}),
            (10, 210, {"requests": 85}),
            (10, 210, {"estimated_usd": 4.99}),
        ):
            with self.assertRaises(ValueError):
                remaining(plan, record, {**report, **change}, start, now)
