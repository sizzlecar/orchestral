import unittest
from copy import deepcopy

from meter_timing import measure


class TimingTests(unittest.TestCase):
    def setUp(self):
        self.rows = [
            {
                "id": str(i),
                "turn": 1,
                "index": i,
                "ms": 0,
                "reserved_usd": 1,
                "http_status": 200,
                "streamed": True,
                "timing_ns": {
                    "received": a - 1,
                    "upstream": a,
                    "headers": a + 1,
                    "body": a + 2,
                    "eof": b,
                    "finished": b + 1,
                },
            }
            for i, (a, b) in enumerate([(1, 30), (3, 14), (12, 45), (51, 60)], 1)
        ]
        self.starts = [{"id": r["id"], "index": r["index"]} for r in self.rows]

    def test_union_nested_and_overlapping_requests_preserves_gaps(self):
        r = measure(self.rows, self.starts[::-1])
        self.assertEqual(
            r["upstream_to_eof"], {"active": 53, "overlap_excess": 29, "between": 6}
        )
        self.assertEqual(r["p50_to_body"], 2)
        self.assertTrue(all(s["to_delta"] is None for s in r["samples"]))

    def test_unavailable_missing_or_different_receipts_are_not_zero_delays(self):
        for changes in (
            {"timing_ns": None},
            {"turn": 2},
            {"disconnected": True},
            {"ms": 10},
            {"http_status": 429},
            {"id": "1"},
        ):
            rows = deepcopy(self.rows)
            rows[1].update(changes)
            with self.assertRaises(ValueError):
                measure(rows, self.starts)
        with self.assertRaises(ValueError):
            measure(self.rows, self.starts[:-1])

    def test_invalid_milestones_are_rejected(self):
        for key, val in [
            ("body", False),
            ("eof", 0),
            ("first_delta", 2),
            ("body", None),
            ("received", -1),
        ]:
            rows = deepcopy(self.rows)
            rows[1]["timing_ns"][key] = val
            with self.assertRaises(ValueError):
                measure(rows, self.starts)
