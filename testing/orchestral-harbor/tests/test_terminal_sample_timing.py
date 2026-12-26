import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from terminal_sample_timing import intervals


class SampleTimingTests(unittest.TestCase):
    def setUp(self):
        self.starts = [{"id": f"r{i}", "index": i} for i in (1, 2)]
        self.rows = [
            {
                **r,
                "turn": 1,
                "reserved_usd": 0.01,
                "ms": 8,
                "http_status": 200,
                "streamed": True,
                "request_bytes": 100,
                "calls": ["read"],
                "timing_ns": {
                    k: (start + t) * 1_000_000
                    for k, t in zip(
                        ("received", "upstream", "headers", "body", "eof", "finished"),
                        (0, 1, 2, 3, 7, 8),
                        strict=True,
                    )
                },
            }
            for r, start in zip(self.starts, (10, 23), strict=True)
        ]

    def test_aggregate_does_not_count_gaps_as_request_time(self):
        result = intervals(self.rows, self.starts)
        self.assertEqual(
            result,
            {
                "upstream_ms": 12,
                "other_relay_ms": 4,
                "between_requests_ms": 5,
                "longest_gap_ms": 5,
                "requests": 2,
                "tools": {"read": 2},
                "bytes": 200,
            },
        )

    def test_overlap_or_missing_charge_is_not_a_serial_sample(self):
        with self.assertRaises(ValueError):
            intervals(self.rows, self.starts[:-1])
        self.rows[1]["timing_ns"] = self.rows[0]["timing_ns"]
        with self.assertRaises(ValueError):
            intervals(self.rows, self.starts)
