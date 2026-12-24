import unittest

from c_replay_audit import REFERENCE, confirm, inventory, read


class CReplayAudit(unittest.TestCase):
    def test_reject_missing_duplicate_and_changed_check(self):
        good = read(REFERENCE)["rows"]
        self.assertEqual(len(inventory(good)), 12)
        for rows in (
            good[:-1],
            good + [good[0]],
            [*good[1:], good[1]],
            [{**good[0], "checks": []}, *good[1:]],
        ):
            with self.assertRaises(ValueError):
                inventory(rows)

    def test_require_one_exact_success(self):
        log = (
            "running 1 test\ntest ns::test ... ok\n"
            "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 50 filtered out; finished in 0.12s\n"
        )
        self.assertTrue(confirm(log, "ns::test"))
        for wrong in (
            log + log,
            log.replace("ns::test", "ns::test_more"),
            log.replace("0 ignored", "1 ignored"),
            log.replace("1 passed", "0 passed"),
            log.replace(" ... ok", " ... FAILED"),
        ):
            self.assertFalse(confirm(wrong, "ns::test"))
