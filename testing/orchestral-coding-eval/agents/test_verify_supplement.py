import unittest

from a_campaign import rotation
from verify_supplement import OLD, read, split


class SupplementChecks(unittest.TestCase):
    def setUp(self):
        self.plan = read(OLD)
        prefixes = [8, 8, 8, 9]
        self.remaining = []
        for n, task in zip(prefixes, self.plan["tasks"], strict=True):
            self.remaining.extend([r for r in self.plan["order"] if r[0] == task][n:])
        self.broken = self.remaining[12]

    def test_partial_peer_in_another_queue_is_retained(self):
        self.assertEqual(split(self.plan, self.remaining, self.broken), [8, 8, 8, 9])
        self.assertEqual(len(self.remaining), 47)
        self.assertEqual(self.remaining[-11][2], "orch")
        self.assertEqual(
            self.plan["order"], rotation(self.plan["tasks"], list(self.plan["clients"]))
        )

    def test_missing_peer_or_reordered_group_rejected(self):
        for rows in [
            self.remaining[1:] + self.remaining[:1],
            self.remaining[:12] + self.remaining[13:],
            self.remaining[:-1],
            self.remaining * 2,
        ]:
            with self.assertRaises(ValueError):
                split(self.plan, rows, self.broken)
        with self.assertRaises(ValueError):
            split(self.plan, self.remaining, self.remaining[13])
