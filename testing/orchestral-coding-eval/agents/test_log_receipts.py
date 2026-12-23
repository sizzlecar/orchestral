import unittest

from log_diagnosis import CASES, schedule
from log_receipts import metadata, metrics, verify_page


class LogReceiptTests(unittest.TestCase):
    def test_page_boundaries_and_bytes_are_required(self):
        raw = "x中文".encode()
        page = {
            "offset": 1,
            "next_offset": 4,
            "bytes_read": 3,
            "content": "中",
            "complete": False,
            "total_bytes": 7,
        }
        verify_page(page, raw)
        for key, wrong in (
            ("next_offset", 5),
            ("bytes_read", 1),
            ("content", "文"),
            ("complete", True),
            ("offset", 0),
            ("total_bytes", 4),
        ):
            with self.assertRaises(ValueError):
                verify_page({**page, key: wrong}, raw)

    def test_registered_binary_and_model_bound_to_each_attempt(self):
        meta = {
            "model": "m",
            "reasoning": "medium",
            "clients": {"baseline": "old", "orch": "new"},
            "sources": {"meter.py": "m1"},
            "limits": [90, 8, 1024],
        }
        manifest = {
            "model": "m",
            "reasoning": "medium",
            "client": "orch",
            "binary": "old",
            "context": 131072,
            "limits": [8, 1024],
            "native_step_limit": 8,
            "sources": meta["sources"],
        }
        self.assertEqual(metadata(meta, manifest, "baseline"), "orch")
        for key, bad in (
            ("binary", "new"),
            ("model", "other"),
            ("sources", {}),
            ("limits", [9, 1024]),
        ):
            with self.assertRaises(ValueError):
                metadata(meta, {**manifest, key: bad}, "baseline")

    def test_incomplete_panel_and_sensitivity_cannot_raise_primary_score(self):
        samples = []
        for name, rep, arm in schedule(CASES):
            rejected = arm == "orch" and name == "worker"
            samples.append(
                {
                    "order": [name, rep, arm],
                    "passed": not rejected,
                    "commands": 1 + int(rejected),
                    "once": True,
                    "single_exit": True,
                    "starts": 1,
                    "allowed": True,
                    "clean": True,
                    "exact": True,
                    "complete": True,
                    "delivered": True,
                    "evidence": True,
                    "exact_log": True,
                    "pages": 0,
                    "timeout": False,
                    "ms": 100,
                    "usage": {
                        "issues": [],
                        "uncached": 50,
                        "usd": 0.01,
                        "observed": {
                            "input": 50,
                            "cached": 0,
                            "uncached": 50,
                            "requests": 2,
                            "output": 5,
                        },
                    },
                }
            )
        stats = metrics(samples, draws=12)
        self.assertEqual(stats["totals"]["orch"]["passed"], 15)
        self.assertEqual(
            stats["totals"]["orch"]["one_actual_run_with_correct_answer"], 20
        )
        self.assertFalse(any(stats["gates"].values()))
        with self.assertRaises(ValueError):
            metrics(samples[1:], draws=12)
        with self.assertRaises(ValueError):
            metrics([*samples, samples[0]], draws=12)

    def test_numbered_original_requires_zero_extra_pages(self):
        from log_diagnosis import FOLLOWUP

        rows = []
        for order in schedule(FOLLOWUP):
            rows.append(
                dict.fromkeys(
                    (
                        "passed",
                        "once",
                        "single_exit",
                        "allowed",
                        "clean",
                        "delivered",
                        "evidence",
                        "exact",
                        "complete",
                        "exact_log",
                    ),
                    True,
                )
                | {
                    "order": order,
                    "starts": 1,
                    "commands": 1,
                    "timeout": False,
                    "pages": int(order == ("migration", 1, "orch")),
                    "ms": 200,
                    "usage": {
                        "issues": [],
                        "uncached": 100,
                        "usd": 0.01,
                        "observed": {
                            "input": 100,
                            "cached": 0,
                            "uncached": 100,
                            "requests": 2,
                            "output": 5,
                        },
                    },
                }
            )
        gates = metrics(rows, draws=12, numbered=True)["gates"]
        self.assertTrue(gates["all_cases"])
        self.assertFalse(gates["original_without_pages"])
        with self.assertRaises(ValueError):
            metrics(rows, draws=12)
