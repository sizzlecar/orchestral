import statistics
import threading
import unittest
from collections import Counter

from checks.queue.check import exercise
from exercise_receipts import read
from exercises import HERE, sha
from queue_review import REG


class QueueReviewTest(unittest.TestCase):
    def test_reference_and_duplicate_claim_defect(self):
        def store(defect):
            lock = threading.Lock()
            items = {}

            def command(action, key=None):
                with lock:
                    if action == "add":
                        if key in items:
                            return "duplicate"
                        items[key] = "pending"
                        return "added"
                    if action == "done":
                        self.assertEqual(items[key], "claimed")
                        items[key] = "done"
                        return "done"
                    for name, state in items.items():
                        if state == "pending":
                            if not defect:
                                items[name] = "claimed"
                            return name
                    return "empty"

            return command

        exercise(store(False))
        with self.assertRaisesRegex(ValueError, "claim mismatch"):
            exercise(store(True))

    def test_paired_receipts(self):
        reports = HERE.parent / "reports"
        data = read(reports / "2026-12-26-queue.json")
        identity = read(reports / "2026-12-26-nonpassing-package.json")["archive"]
        self.assertEqual(data["registration"], REG)
        self.assertEqual(
            data["clients"]["orch"]["sha256"], identity["executable_sha256"]
        )
        for key, digest in data["review_sources"].items():
            self.assertEqual(sha(HERE / key), digest)
        self.assertTrue(data["metering_complete"])
        self.assertFalse(data["missing"])
        rows = data["attempts"]
        self.assertEqual([r["client"] for r in rows], ["orch", "pi", "opencode"])
        self.assertEqual(sum(len(r["tools"]) for r in rows), 35)
        self.assertAlmostEqual(
            sum(r["usage"]["usd"] for r in rows), data["estimated_usd"]
        )
        for row in rows:
            self.assertTrue(row["delivered_within_limits"])
            self.assertTrue(row["checks"]["original"]["behavior"])
            self.assertTrue(row["checks"]["burst"]["behavior"])
            self.assertGreater(row["checks"]["docs"]["tests"], 0)

    def test_cache_counterbalance(self):
        data = read(HERE.parent / "reports/2026-12-26-queue.json")
        timings = data["timing"]
        self.assertEqual(timings["delta"], data["attempts"][0]["delta"])
        self.assertEqual(timings["script"], sha(HERE / "checks/queue_timing/check.py"))
        rows = timings["rows"]
        self.assertEqual(len(rows), 16)
        for i in range(4):
            self.assertEqual(
                Counter(r[0] for r in rows[i::4]), Counter(timings["median_ms"].keys())
            )
        for name, median in timings["median_ms"].items():
            self.assertEqual(
                median, statistics.median(r[1] for r in rows if r[0] == name)
            )
        self.assertTrue(all(r[2] == r[3] == 0 for r in rows if r[0] == "isolated"))
