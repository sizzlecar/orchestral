import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import terminal_replacement as runner
from terminal_parallel import RequestCapacity
from terminal_trials import REQUESTS, sha256


class ReplacementTests(unittest.TestCase):
    def test_oracle_cache_only_for_allowed_package_registries(self):
        controls = runner.terminal_controls
        hosts = ["pypi.org", "files.pythonhosted.org"]
        for mode, allowed, expected in (
            ("no-network", hosts, False),
            ("allowlist", hosts[:1], False),
            ("allowlist", hosts[1:], False),
            ("allowlist", hosts, True),
        ):
            policy = {"network_mode": mode, "allowed_hosts": allowed}
            env = controls.oracle_env({"policy": policy})
            self.assertEqual(env.get("PIP_NO_INDEX") == "1", expected)
            self.assertEqual("PIP_FIND_LINKS" in env, expected)
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            f = folder / "file.whl"
            f.write_bytes(b"data")
            key = hashlib.sha256(json.dumps({f.name: sha256(f)}).encode()).hexdigest()
            with patch.object(controls, "ORACLE_WHEELS", key):
                controls.verify_oracle_wheels(folder)
                f.write_bytes(b"other")
                with self.assertRaises(ValueError):
                    controls.verify_oracle_wheels(folder)
                f.unlink()
                f.symlink_to(folder)
                with self.assertRaises(ValueError):
                    controls.verify_oracle_wheels(folder)

    def test_inflight_exposure_includes_other_workers(self):
        capacity = RequestCapacity(2 * REQUESTS)
        capacity.claim()
        capacity.claim()
        with self.assertRaises(ValueError):
            capacity.claim()
        capacity.settle(3)
        with self.assertRaises(ValueError):
            capacity.claim()
        capacity.settle(8)
        capacity.claim()
        self.assertEqual(capacity.remaining, REQUESTS - 11)
        for value in (0, REQUESTS + 1):
            with self.assertRaises(ValueError):
                capacity.settle(value)

    def test_reservations_keep_the_original_start_time_and_cost(self):
        meta = {
            "wall_seconds": 1000,
            "request_cap": 500,
            "usd_cap": 25,
            "order": [1, 2, 3],
        }
        summary = {
            "trials": [{}, {}, {}],
            "plan": "base",
            "requests": 245,
            "estimated_usd": 8,
        }
        start = {"time": 2000, "sha256": "base"}
        value = runner.budget(meta, summary, start, "base", 2300)
        self.assertEqual(
            value, {"deadline": 3000, "usd_remaining": 17, "requests_remaining": 255}
        )
        for change in (
            {"plan": "unknown"},
            {"requests": 490},
            {"trials": []},
            {"estimated_usd": 26},
        ):
            with self.assertRaises(ValueError):
                runner.budget(meta, {**summary, **change}, start, "base", 2300)
        with self.assertRaises(ValueError):
            runner.budget(meta, summary, start, "base", 3001)

    def test_no_reordering_or_partial_replacements(self):
        meta = {
            "order": [
                [slot, rep, a]
                for rep in range(2)
                for slot in "xy"
                for a in ("orch", "pi", "opencode")
            ]
        }
        self.assertEqual(
            runner.selection(meta, [0, 1, 2, 6, 7, 8, 9, 10, 11]),
            [[0, 1, 2, 6, 7, 8], [9, 10, 11]],
        )
        for subset in (
            [],
            [0, 2],
            [0, 1, 3],
            [0, 1, 2, 2],
            [2, 1, 0],
            [15],
            [0, 1, 2, 8],
        ):
            with self.assertRaises(ValueError):
                runner.selection(meta, subset)

    def test_required_consistent_reference_results_for_all_eight_slots(self):
        meta = {
            "inventory": {
                "qualified": {
                    str(i): {
                        "test_count": 3,
                        "test_digest": str(i),
                        "policy": {"network_mode": "no-network"},
                    }
                    for i in range(8)
                }
            },
            "verifier_transport": {},
        }
        rows = [
            {
                "identities": str(i % 8),
                "oracle_env": {"PIP_DEFAULT_TIMEOUT": "90"},
                "tests": 3,
                "receipt": str(i),
                "lock": "a",
                "ctrf": "b",
                "stdout": "c",
            }
            for i in range(24)
        ]
        report = {
            "original": "base",
            "plan": "new",
            "files": {},
            "runner": sha256(Path(runner.terminal_controls.__file__)),
            "oracle_env": {"PIP_DEFAULT_TIMEOUT": "90"},
            "oracle_wheels": runner.terminal_controls.ORACLE_WHEELS,
            "references": rows,
        }
        runner.verify_references(meta, "new", "base", report)
        with self.assertRaises(ValueError):
            runner.verify_references(
                meta, "new", "base", dict(report, oracle_wheels="changed")
            )
        with patch.dict(rows[2], oracle_env={}), self.assertRaises(ValueError):
            runner.verify_references(meta, "new", "base", report)
        for env in (
            None,
            {},
            {"PIP_DEFAULT_TIMEOUT": "90", "PIP_INDEX_URL": "unexpected"},
        ):
            with self.assertRaises(ValueError):
                runner.verify_references(
                    meta, "new", "base", {**report, "oracle_env": env}
                )
        for changed in (
            rows[:-1],
            rows[:-1] + [rows[7]],
            rows[::-1],
            rows[:-1] + [{**rows[-1], "tests": 0}],
        ):
            with self.assertRaises(ValueError):
                runner.verify_references(
                    meta, "new", "base", {**report, "references": changed}
                )

    def test_reused_receipts_and_cost_overruns_are_rejected(self):
        initial = {"trials": [{"order": i, "receipt": str(i)} for i in range(6)]}
        rows = [{"order": i, "receipt": str(i + 3)} for i in range(3, 6)]
        extra = {"requests": 21, "estimated_usd": 1.2, "trials": rows}
        record = {"positions": [3, 4, 5], "requests_remaining": 100, "usd_remaining": 2}
        runner.validate_usage(initial, extra, record)
        for delta in (
            {"requests": 101},
            {"estimated_usd": 2.1},
            {"trials": rows[::-1]},
            {"trials": initial["trials"][3:]},
        ):
            with self.assertRaises(ValueError):
                runner.validate_usage(initial, {**extra, **delta}, record)
