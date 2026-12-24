import json
import tempfile
import unittest
from pathlib import Path

from a_campaign import rotation
from sleep_recovery import local_plan, partitions, trace_failure


class SerialContinuationTest(unittest.TestCase):
    def test_order_survives_local_renumbering_and_task_offset(self):
        for width in [3, 4]:
            arms = list("abcd"[:width])
            order = rotation(["first", "interrupted", "second", "last"], arms)
            plan = {"clients": {a: a for a in arms}, "wall_seconds": 1500}
            for offset in range(0, len(order), width):
                suffix = order[offset:]
                actual = []
                for group in partitions(plan, suffix):
                    local, _ = local_plan(plan, group, 100)
                    actual.extend(
                        [task, rep + group[0][1] - 1, arm]
                        for task, rep, arm in local["order"]
                    )
                self.assertEqual(actual, suffix)

    def test_do_not_accept_reordered_or_partial_untouched_task(self):
        plan = {"clients": dict.fromkeys("abc"), "wall_seconds": 1500}
        full = rotation(["one", "two"], list("abc"))
        for group in (full[:-1], full[:-3], full[:4] + [full[5], full[4]] + full[6:]):
            with self.assertRaises(ValueError):
                local_plan(plan, group, 500)

    def test_open_reservation_needs_start_and_no_response(self):
        ids = ["first", "last"]
        holds = [{"id": i, "phase": "reserve", "usd": 0.05} for i in ids]
        starts = [{"id": i, "index": n} for n, i in enumerate(ids, 1)]
        error = {
            **starts[0],
            "rejected": "gaierror",
            "reserved_usd": 0.05,
            "delivered": False,
        }
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "turn-1.jsonl"

            def write(row):
                p.write_text(json.dumps(row) + "\n")

            p.with_suffix(".starts").write_text(
                "".join(json.dumps(r) + "\n" for r in starts)
            )
            write(error)
            trace_failure(p, holds, ("gaierror", None))
            for change in (
                {"delivered": True},
                {"provider_request_id": "response"},
                {"http_status": 200},
                {"reserved_usd": 0.01},
                {"id": "last"},
            ):
                write({**error, **change})
                with self.assertRaises(ValueError):
                    trace_failure(p, holds, ("gaierror", None))
            write(error)
            with self.assertRaises(ValueError):
                trace_failure(p, holds[::-1], ("gaierror", None))
