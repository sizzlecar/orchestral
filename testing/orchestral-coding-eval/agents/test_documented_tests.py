import unittest

from checks.readme.check import count_success, documented


class DocumentedTests(unittest.TestCase):
    def test_unittest_invocation_subset_without_shell_evaluation(self):
        self.assertEqual(
            documented("Use this\npython3 -m unittest discover -s tests -v"),
            ["-m", "unittest", "discover", "-s", "tests", "-v"],
        )
        for suffix in (
            " && true",
            "; exit 0",
            " ../other.py",
            " --help",
            " $(id)",
            "\npython3 -m unittest discover",
        ):
            with self.assertRaises(ValueError):
                documented("python3 -m unittest -v" + suffix)

    def test_only_single_positive_suite_with_plain_ok_is_accepted(self):
        success = b"Ran 3 tests in 0.001s\n\nOK\n"
        self.assertEqual(count_success(success), 3)
        self.assertEqual(count_success(b"Ran 1 test in 0.100s\nOK"), 1)
        for data in (
            success + success,
            b"OK",
            b"Ran 0 tests in 0.0s\nOK",
            success.replace(b"OK", b"OK (skipped=1)"),
            success.replace(b"OK", b"FAILED"),
        ):
            with self.assertRaises(ValueError):
                count_success(data)
