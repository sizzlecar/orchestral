"""A workers can interleave only across whole registered tasks."""

import json
import tempfile
import unittest
from pathlib import Path

from a_receipts import reconcile_workers, stopped, worker_assignment
from meter import quote


class WorkerAccounting(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ledger = self.root / "ledger.jsonl"
        self.plan = {
            "scope": "stage A",
            "task_workers": 2,
            "worker_tasks": [["one", "three"], ["two", "four"]],
            "tasks": ["one", "two", "three", "four"],
            "order": [[task, 1, "client"] for task in ("one", "two", "three", "four")],
            "clients": {"client": {}},
            "usd_cap": 1,
        }

    def charge(self, name):
        usage = {
            "input_tokens": 10,
            "input_tokens_details": {"cached_tokens": 0},
            "output_tokens": 5,
        }
        model = "gpt-6-luna"
        return {
            "id": name,
            "provider_request_id": "p" + name,
            "response_id": "r" + name,
            "index": 1,
            "model": model,
            "requested_model": model,
            "usage": usage,
            "reserved_usd": 0.3,
            "estimated_usd": quote(model, usage),
        }

    def record(self, *events):
        with self.ledger.open("w") as stream:
            for name in events:
                phase = "reserve" if name.isupper() else "settle"
                key = name.lower()
                charge = self.charge(key)
                amount = charge[
                    "reserved_usd" if phase == "reserve" else "estimated_usd"
                ]
                print(
                    json.dumps({"id": key, "phase": phase, "usd": amount}), file=stream
                )

    def test_each_worker_preserves_its_order_and_all_share_the_cap(self):
        a, b, c = map(self.charge, "abc")
        self.record("A", "B", "b", "C", "a", "c")
        streams = [[a, c], [b]]
        self.assertAlmostEqual(
            reconcile_workers(self.ledger, streams, 1), 3 * a["estimated_usd"]
        )
        for invalid in (
            [[a, c, b]],
            [[c, a], [b]],
            [[a], [b]],
            [[a, c], [a, b]],
            [[a, c], [dict(b, response_id=a["response_id"])]],
            [[a, c], [dict(b, provider_request_id=a["provider_request_id"])]],
            [[a, c], [dict(b, model="other")]],
        ):
            with self.assertRaises(ValueError):
                reconcile_workers(self.ledger, invalid, 1)
        with self.assertRaisesRegex(ValueError, "cap"):
            reconcile_workers(self.ledger, streams, 0.5)
        self.record("A", "B", "b", "C", "a")
        with self.assertRaises(ValueError):
            reconcile_workers(self.ledger, streams, 1)

    def test_assignment_is_determined_by_registered_catalog_position(self):
        self.assertEqual(
            worker_assignment(self.plan), {"one": 0, "two": 1, "three": 0, "four": 1}
        )
        for changed in (
            {"task_workers": True},
            {"task_workers": 3},
            {"worker_tasks": [["one", "two"], ["three", "four"]]},
            {"scope": "stage B"},
        ):
            with self.assertRaises(ValueError):
                worker_assignment(dict(self.plan, **changed))

    def test_stopping_a_worker_does_not_erase_another_in_flight_charge(self):
        self.record("A", "B", "b", "a")
        marker = self.root / "stopped.json"
        marker.write_text(json.dumps({"completed_attempts": 2}))
        for task, name, status in (
            ("one", "a", "infrastructure_error"),
            ("two", "b", "passed"),
        ):
            attempt = self.root / "client-0" / task / "attempt-1"
            meter = attempt / "meter"
            meter.mkdir(parents=True)
            (attempt / "result.json").write_text(json.dumps({"status": status}))
            (meter / "turn-1.starts").write_text(json.dumps({"index": 1, "id": name}))
            (meter / "turn-1.jsonl").write_text(json.dumps(self.charge(name)))
        result = stopped(self.root, self.plan, self.ledger)
        self.assertFalse(result["metering_complete"])
        self.assertIsNone(result["estimated_usd"])
        self.assertEqual([x[0] for x in result["missing"]], ["one", "three", "four"])
        audit = result["stop"]
        self.assertEqual(
            (audit["completed"], audit["interrupted_request_starts"]), (1, 1)
        )
        self.assertAlmostEqual(
            audit["settled_usd_before_stop"], 2 * self.charge("a")["estimated_usd"]
        )
        self.record("A", "B", "b")
        self.assertIsNone(
            stopped(self.root, self.plan, self.ledger)["stop"][
                "settled_usd_before_stop"
            ]
        )
        late = self.root / "client-0/three/attempt-1"
        late.mkdir(parents=True)
        (late / "result.json").write_text('{"status":"passed"}')
        with self.assertRaisesRegex(ValueError, "after worker stopped"):
            stopped(self.root, self.plan, self.ledger)
