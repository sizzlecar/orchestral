import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import terminal_sample as sample
import terminal_sample_timing as timing


class SampleReportTests(unittest.TestCase):
    def test_frozen_client_sample_receipts_are_paired(self):
        root = (
            Path(sample.__file__).resolve().parents[1]
            / "orchestral-coding-eval/reports"
        )
        path = root / "2026-12-26-terminal-sample.json"
        data = json.loads(path.read_text())
        intervals = sample.read(root / "2026-12-26-terminal-sample-timing.json")
        self.assertEqual(intervals["registration"], data["registration"])
        self.assertEqual(intervals["source"], sample.sha256(path))
        self.assertEqual(intervals["driver"], sample.sha256(Path(timing.__file__)))
        self.assertEqual(data["sample"]["driver"], sample.sha256(Path(sample.__file__)))
        self.assertEqual(data["sample"]["parent"], sample.PARENT)
        self.assertEqual(data["network"], {"network_mode": "no-network"})
        self.assertEqual(data["model"], sample.MODEL)
        self.assertEqual(data["effort"], "medium")
        self.assertEqual(len(data["rows"]), 3)
        self.assertEqual(len({r["receipt"] for r in data["rows"]}), 3)
        self.assertEqual({r["client"] for r in data["rows"]}, set(sample.BINARIES))
        self.assertEqual(sum(r["requests"] for r in data["rows"]), data["requests"])
        self.assertLessEqual(data["requests"], data["sample"]["request_cap"])
        self.assertAlmostEqual(
            sum(r["estimated_usd"] for r in data["rows"]), data["estimated_usd"]
        )
        self.assertLess(data["estimated_usd"], data["cost_limit"])
        for i, r, t in zip(
            data["sample"]["positions"], data["rows"], intervals["rows"], strict=True
        ):
            self.assertEqual(i, r["position"])
            for key in ("client", "requests", "elapsed_ms"):
                self.assertEqual(t[key], r[key])
            self.assertEqual(r["proof"]["receipt"], r["receipt"])
            self.assertEqual(r["proof"]["classification"], r["verifier"])
            self.assertEqual(bool(r["tests"]), r["verification"])
            if r["verification"]:
                self.assertEqual(r["tests"]["tests"], data["test_count"])
                self.assertEqual(r["tests"]["identities"], data["test_digest"])
                self.assertEqual(r["tests"]["ctrf"], r["proof"]["ctrf"])
                self.assertEqual(r["tests"]["stdout"], r["proof"]["log"])
            if r["delivery"]:
                self.assertEqual(r["exit_code"], 0)
                self.assertTrue(r["answer_digest"])
                self.assertLessEqual(r["elapsed_ms"], 1000 * data["seconds"])
