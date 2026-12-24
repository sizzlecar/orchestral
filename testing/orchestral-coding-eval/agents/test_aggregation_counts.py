import unittest

from aggregation_counts import OBSERVE, parse_counts, trace_source
from d_bounds import blockers


class CountsTest(unittest.TestCase):
    def test_observation_only_in_production(self):
        code = "    elapsed.sort_unstable();\n    let p95 = elapsed\n"
        source = code + "#[cfg(test)]" + code
        traced = trace_source(source)
        self.assertEqual(traced.replace(OBSERVE, ""), source)
        self.assertTrue(traced.endswith("#[cfg(test)]" + code))
        for invalid in (code, code + source, traced):
            with self.assertRaises(ValueError):
                trace_source(invalid)

    def test_cross_test_attribution_and_missing_traces(self):
        sample = "D07-ELAPSED t 20\n"
        self.assertEqual(parse_counts(sample * 2, ["t"]), {"t": [20, 20]})
        for text in (
            sample,
            sample + "D07-ELAPSED other 21\n",
            sample + "D07-ELAPSED y -1\n",
        ):
            with self.assertRaises(ValueError):
                parse_counts(text, ["t", "y"])

    def test_records_are_not_valid_durations(self):
        row = {"trace": {"calls": {"t": [0, 19, 20, 20]}, "absent": [21]}}
        self.assertEqual(blockers("D07", row), ["missing_p95_samples"])
        row["trace"]["calls"]["t"].append(21)
        with self.assertRaises(ValueError):
            blockers("D07", row)
        row["trace"]["absent"] = []
        self.assertEqual(blockers("D07", row), [])
        self.assertEqual(blockers("D07", {"trace": None}), [])
