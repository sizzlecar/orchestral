import unittest

from verify_groups import OLD, PRIOR, read, replacement


class LastGroups(unittest.TestCase):
    def test_only_full_new_groups_in_original_order(self):
        plan, receipt = read(OLD), read(PRIOR)
        a, b, c, _ = plan["tasks"]
        first = [a, 5, "pi"]
        counts, order = replacement(plan, receipt, [first, [c, 5, "opencode"]])
        self.assertEqual(counts, [16, 20, 16, 20])
        self.assertEqual(
            order, [e for e in plan["order"] if e[0] in (a, c) and e[1] == 5]
        )
        for other in (first, [b, 3, "orch"], [c, 4, "opencode"]):
            with self.assertRaises(ValueError):
                replacement(plan, receipt, [first, other])
