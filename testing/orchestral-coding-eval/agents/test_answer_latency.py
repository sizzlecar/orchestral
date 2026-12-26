import unittest

from answer_latency import rank, split


def metric(n, duration, turns=1):
    return {"turns": turns, "requests": n + turns, "other_requests_ms": n * duration}


class Latency(unittest.TestCase):
    def test_same_speed_multiple_turns(self):
        self.assertEqual(
            split(metric(4, 300, 2), metric(3, 300, 2)),
            {"count_component_ms": 300, "duration_component_ms": 0},
        )

    def test_symmetric_attribution(self):
        a, b = metric(4, 15), metric(2, 20)
        x, y = split(a, b), split(b, a)
        self.assertEqual(x, {"count_component_ms": 35, "duration_component_ms": -15})
        self.assertEqual(x, {k: -v for k, v in y.items()})

    def test_nearest_rank(self):
        self.assertEqual(rank([2, 1, 4, 3]), 2)
        self.assertEqual(rank(list(range(1, 101)), 0.95), 95)
