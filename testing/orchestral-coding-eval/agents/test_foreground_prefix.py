import unittest

from foreground_prefix import tokens
from meter import quote


class CostBreakdown(unittest.TestCase):
    def test_cache_writes_are_in_uncached_input_without_charging_twice(self):
        usage = {
            "input_tokens": 80,
            "input_tokens_details": {"cached_tokens": 30, "cache_write_tokens": 40},
            "output_tokens": 20,
            "output_tokens_details": {"reasoning_tokens": 15},
        }
        model = "gpt-6-luna"
        row = {"usage": usage, "model": model, "estimated_usd": quote(model, usage)}
        result = tokens([row] * 3)
        self.assertEqual(
            (result["first_uncached"], result["later_uncached"]), (50, 100)
        )
        self.assertEqual(
            (result["ordinary"], result["cache"], result["writes"]), (30, 90, 120)
        )
        self.assertEqual(
            result["nanousd"], (10 * 100 + 30 * 10 + 40 * 125 + 20 * 500) * 3
        )
        with self.assertRaises(ValueError):
            tokens([{**row, "estimated_usd": 0.0}])
