import unittest

from recovered_rotation import check_window, derive


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        self.plan = {"clients": {k: k for k in "abcd"}, "wall_seconds": 600}
        self.group = [
            ["example", num, arm]
            for num, order in [(4, "cdab"), (5, "dabc")]
            for arm in order
        ]
        self.registration = {"order": self.group, "remaining_seconds": 100}

    def test_local_order_keeps_the_logical_rotation(self):
        local, reps = derive(self.plan, self.group, self.registration)
        self.assertEqual(reps, 2)
        self.assertEqual(list(local["clients"]), list("cdab"))
        self.assertEqual(
            local["order"], [[name, rep - 3, arm] for name, rep, arm in self.group]
        )
        self.assertEqual(self.group[0][1], 4)

    def test_reject_reordered_missing_or_extended_recovery(self):
        for group in (
            [],
            self.group[:-1],
            self.group[:4] + self.group[:4],
            self.group[:4] + self.group[5:] + self.group[4:5],
        ):
            with self.assertRaises(ValueError):
                derive(self.plan, group, {**self.registration, "order": group})
        for seconds in (0, 600, 999, True):
            with self.assertRaises(ValueError):
                derive(
                    self.plan,
                    self.group,
                    {**self.registration, "remaining_seconds": seconds},
                )

    def test_window_includes_both_reserved_and_actual_time(self):
        check_window(10, 100, 20, 80, 99)
        for start, end, seconds in [
            (9, 90, 80),
            (20, 101, 80),
            (50, 70, 51),
            (70, 69, 5),
        ]:
            with self.assertRaisesRegex(ValueError, "wall time"):
                check_window(10, 100, start, seconds, end)
