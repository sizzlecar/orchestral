import copy
import unittest
from itertools import product

from exercise_receipts import read
from exercises import HERE, sha
from prefix_selection import ORDER, compare, parse


def samples():
    return [
        f"FOLLOW_UP {n} {flag} {rep} 3 1 123 {'f' * 64}"
        for n, flag, rep in product((20, 80), ("true", "false"), range(1, 6))
    ]


class Selection(unittest.TestCase):
    def test_missing_duplicate_and_lost_hard_measurement(self):
        rows = samples()
        for invalid in (
            rows[1:],
            rows + [rows[0]],
            [r.replace("3 1 123", "3 0 123") for r in rows],
        ):
            with self.assertRaises(ValueError):
                parse(invalid)

    def test_changed_outcome_is_not_a_timing_improvement(self):
        blocks = [copy.deepcopy(parse(samples())) for _ in ORDER]
        self.assertEqual(len(compare(blocks)), 4)
        blocks[2][80, "true", 5]["digest"] = "0" * 64
        with self.assertRaises(ValueError):
            compare(blocks)

    def test_profile_and_controls(self):
        data = read(HERE.parent / "reports/2026-12-26-prefix-selection.json")
        self.assertEqual(data["driver"], sha(HERE / "prefix_selection.py"))
        self.assertEqual(data["order"], list(ORDER))
        self.assertEqual(len(data["results"]), 4)
        for row in data["results"]:
            old, new = row["baseline"], row["next"]
            for stats in (old, new):
                self.assertEqual(stats["hard_counts"], 1)
                self.assertEqual(len(stats["ns"]), 10)
            self.assertEqual(
                old["estimates"], row["tool_exchanges"] + 3 + int(row["anchor"])
            )
            self.assertEqual(new["estimates"], 3 if row["anchor"] else old["estimates"])
