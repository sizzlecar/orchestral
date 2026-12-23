import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from exercise_stage import Stop
from exercises import plan, practice
from parallel_exercises import Worker, repository_revision
from parallel_schedule import chronological, streams


def call(i):
    return {
        "id": str(i),
        "provider_request_id": "r" + str(i),
        "response_id": "s" + str(i),
        "index": 1,
        "reserved_usd": 1,
        "estimated_usd": 0.25,
    }


def events(order):
    return [
        {
            "id": str(abs(i)),
            "phase": "reserve" if i > 0 else "settle",
            "usd": 1 if i > 0 else 0.25,
        }
        for i in order
    ]


class ParallelScheduleTests(unittest.TestCase):
    def test_archive_from_nested_directory_rejected_before_admission(self):
        root = practice.REPO
        revision = practice.git(root, "rev-parse", "HEAD").decode().strip()
        self.assertEqual(repository_revision(root, revision), revision)
        with self.assertRaisesRegex(ValueError, "root"):
            repository_revision(practice.HERE, revision)

    def test_previous_charges_and_concurrent_exposure_consume_remaining_budget(self):
        with tempfile.TemporaryDirectory() as tmp:
            campaign = Mock(
                ledger=Path(tmp) / "ledger.jsonl", cap=1.0, model="gpt-6-luna"
            )
            worker = Worker(campaign, {"usd": 0.1, "requests": 5}, 2, 7)
            worker.before(None, 10, 1)
            campaign.ledger.write_text(json.dumps({"id": "first", "usd": 0.1}))
            with self.assertRaises(Stop):
                worker.before(None, 10, 1)
            worker.limit = 10
            worker.prior["usd"] = 0.9
            with self.assertRaises(Stop):
                worker.before(None, 10, 1)

    def test_original_within_task_order_and_repetitions(self):
        for group, n in [("B", 16), ("D", 20)]:
            order = plan([{"id": f"{group}{i + 1:02}"} for i in range(n)], 5)
            lanes = streams(order)
            self.assertEqual(len(lanes), 4)
            self.assertEqual(
                sorted(i for lane in lanes for i in lane), list(range(15 * n))
            )
            for i in range(n):
                self.assertEqual(
                    sum(set(range(i * 15, i * 15 + 15)) <= set(l) for l in lanes), 1
                )
            for lane in lanes:
                self.assertEqual(lane, sorted(lane))

    def check(self, seq, cap=3, start=6):
        return chronological(
            events(seq),
            [[call(1)], [call(2)], [call(3)]],
            [[0, 1], [2]],
            {0: (0, 5), 1: (start, 10), 2: (0, 9)},
            cap,
        )

    def test_real_admission_order_and_overlapping_reservations(self):
        order = [3, 1, -1, 2, -3, -2]
        self.assertEqual(self.check(order), [call(3), call(1), call(2)])
        with self.assertRaisesRegex(ValueError, "cap exceeded"):
            self.check(order, 2)
        with self.assertRaisesRegex(ValueError, "overlap"):
            self.check(order, start=3)

    def test_reject_out_of_order_or_missing_receipts(self):
        for order in (
            [2, -2, 1, -1, 3, -3],
            [1, -1, 2, -2],
            [1, -1, 2, -2, 3, -3, 4, -4],
            [1, -1, 2, -2, 3, -3, -3],
        ):
            with self.subTest(order=order), self.assertRaises(ValueError):
                self.check(order)

    def test_concurrent_reservation_does_not_hide_missing_local_settlement(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ledger = root / "ledger.jsonl"
            w = Worker(SimpleNamespace(ledger=ledger, cap=5))
            (root / "turn-1.cleanup").write_text(
                json.dumps({"metering_complete": True, "campaign_exhausted": False})
            )
            (root / "turn-1.jsonl").write_text(json.dumps(call(1)))
            ledger.write_text("\n".join(map(json.dumps, events([3, 1, -1]))))
            w.settle(root, 1)
            ledger.write_text("\n".join(map(json.dumps, events([3, 1, -3]))))
            with self.assertRaises(ValueError):
                w.settle(root, 1)
