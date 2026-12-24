import unittest

from exercise_receipts import read
from exercises import HERE, sha
from resume_retention import PANEL, compare


class HistoricalSelection(unittest.TestCase):
    def test_more_visible_calls_can_hide_a_lost_exchange(self):
        delta = compare(
            {"deferred": [3], "visible_calls": 7}, {"deferred": [2], "visible_calls": 8}
        )
        self.assertEqual(delta, {"restored": [3], "displaced": [2]})

    def test_compare_same_inputs_and_preserve_unadjusted_history(self):
        rows = read(HERE.parent / "reports/2026-12-24-resume-retention.json")
        self.assertEqual(rows["source"], sha(PANEL))
        originals = read(PANEL)["observations"]
        orders = [
            [x["task"], x["repetition"], x["arm"]] for x in originals if "replay" in x
        ]
        self.assertEqual(len(orders), 40)
        self.assertEqual(orders, [r["order"] for r in rows["rows"]])
        self.assertTrue(any(r["previous"]["displaced"] for r in rows["rows"]))
        self.assertTrue(any(r["candidate"]["restored"] for r in rows["rows"]))
        for row in rows["rows"]:
            for arm in ("previous", "candidate"):
                measured = compare(row["reference"], row[arm])
                for key, value in measured.items():
                    self.assertEqual(value, row[arm][key])
            self.assertFalse(row["candidate"]["displaced"])
