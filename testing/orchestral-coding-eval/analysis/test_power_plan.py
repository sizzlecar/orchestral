import itertools
import math
import unittest

import numpy as np

from power_plan import bootstrap_bounds, joint, simulate, vector


class PlanningTest(unittest.TestCase):
    def test_exact_percentiles_match_exhaustive_stratified_resampling(self):
        samples = [[1, -1, 0], [-2, 1, 1], [1, -1, 2]]
        hist = np.array([[np.bincount(np.add(s, 2), minlength=5) for s in samples]])
        values = sorted(
            sum(map(sum, triplet))
            for triplet in itertools.product(
                *(itertools.product(s, repeat=3) for s in samples)
            )
        )
        expected = [values[math.ceil(len(values) * q) - 1] for q in (0.025, 0.975)]
        self.assertEqual(bootstrap_bounds(hist)[0].tolist(), expected)

    def test_moments_preserve_the_five_repeat_lattice(self):
        for sd, mean in [(0.1, 0), (0.2, 0), (0.3, 0), (0.2, -0.05)]:
            p = vector(sd, mean)
            vals = np.arange(-2, 3) / 5
            self.assertAlmostEqual(p.sum(), 1)
            self.assertAlmostEqual(p @ vals, mean)
            self.assertAlmostEqual(p @ ((vals - mean) ** 2), sd**2)
        with self.assertRaises(ValueError):
            vector(0.5, 0)

    def test_each_draw_has_paired_outcomes_for_both_peers(self):
        vals = np.arange(-2, 3) / 5
        dist = joint(0.2, 0.2, 0.5, 0)
        self.assertAlmostEqual(vals @ dist @ vals, 0.5 * 0.2**2)
        np.testing.assert_allclose(dist.sum(0), vector(0.2, 0))
        np.testing.assert_allclose(dist.sum(1), vector(0.2, 0))
        result = simulate(24, [0.2] * 3, [0.2] * 3, 1.0, 0, 1000)
        self.assertEqual(result["both"], result["pi"])
        self.assertEqual(result["both"], result["opencode"])

    def test_degenerate_data_are_insufficient_and_runs_are_reproducible(self):
        zeros = simulate(24, [0] * 3, [0] * 3, 0, 0, 100)
        self.assertEqual(zeros["both"], 0)
        self.assertEqual(zeros["degenerate"], 1)
        args = (24, [0.2] * 3, [0.2] * 3, 0.5, 0, 300)
        x = simulate(*args)
        self.assertEqual(x, simulate(*args))
        self.assertLess(x["both"], min(x["pi"], x["opencode"]))
        with self.assertRaises(ValueError):
            simulate(25, *args[1:])


if __name__ == "__main__":
    unittest.main()
