import tempfile
import unittest
from pathlib import Path

from d_packets import check, read, save, stream


class CollectionPackets(unittest.TestCase):
    def test_check_reconstructs_missing_and_delivered_packets(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "packets"
            samples = [
                (
                    {"task": "one", "turns": [{"answer": "visible"}]},
                    {"key": "first", "delivered": True},
                ),
                (
                    {
                        "task": "two",
                        "turns": [{"answer": None, "evidence_issue": "missing"}],
                    },
                    {"key": "second", "delivered": False},
                ),
            ]
            stream(iter(samples), dest)
            self.assertEqual(
                check(iter(samples), dest),
                {
                    "attempts": 2,
                    "turns": 2,
                    "answers": 1,
                    "delivered": 1,
                    "missing_trace": 1,
                },
            )
            with self.assertRaises(ValueError):
                check(iter(samples[:1]), dest)
            name = next(iter(read(dest / "private-index.json")))
            save(dest / "review" / (name + ".json"), {"task": "changed"})
            with self.assertRaises(ValueError):
                check(iter(samples), dest)

    def test_different_linkage_rejected_before_review(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "packets"
            packet = {"turns": [{"answer": "same"}]}
            sources = [{"key": k, "delivered": True} for k in ("a", "b")]
            entries = [(packet, row) for row in sources]
            stream(entries, dest)
            path = dest / "private-index.json"
            index = read(path)
            a, b = index
            index[b]["key"] = index[a]["key"]
            save(path, index)
            with self.assertRaises(ValueError):
                check(entries, dest)
