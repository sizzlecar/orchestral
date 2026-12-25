"""A passing CI job alone must not give credit for unobserved tests."""

import unittest

from candidate_ci_coverage import END_COMMAND, TEST_COMMAND, extract

HEADER = "Running tests/fixture.rs (target/debug/deps/fixture-0123ab)"
EMPTY = "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s"
PASSED = EMPTY.replace("0 passed", "1 passed")
IGNORED = EMPTY.replace("0 ignored", "1 ignored")
WANTED = {"unit::exact": ("C01", "fixture"), "other": ("C02", "fixture")}


def parse(*records, revision="rev"):
    lines = ["rev", TEST_COMMAND, *records, END_COMMAND]
    return extract(
        "\n".join("2026-12-26T01:02:03.000Z " + line for line in lines),
        revision,
        WANTED,
    )


class Coverage(unittest.TestCase):
    def test_header_overtaking_an_empty_suite(self):
        other = HEADER.replace("fixture", "other")
        data = parse(
            other,
            HEADER,
            "running 0 tests",
            EMPTY,
            "running 1 test",
            "test unit::exact ... ok",
            PASSED,
        )
        self.assertEqual(data["counts"], {"ok": 1, "not_observed": 1})
        self.assertEqual(data["all_checks_observed_ok"], ["C01"])

    def test_windows_header_and_ignored_do_not_count_as_success(self):
        header = HEADER.replace("/", chr(92)).replace("ab)", "ab.exe)")
        data = parse(
            header,
            "running 1 test",
            "test unit::exact ... ignored, local only",
            IGNORED,
        )
        self.assertEqual(data["counts"], {"ignored": 1, "not_observed": 1})
        self.assertEqual(data["all_checks_observed_ok"], [])

    def test_reject_wrong_revision_target_incomplete_or_duplicated_rows(self):
        case = [HEADER, "running 1 test", "test unit::exact ... ok", PASSED]
        with self.assertRaises(AssertionError):
            parse(*case, revision="different")
        for rows in (
            [HEADER.replace("fixture", "other"), *case[1:]],
            case[:-1],
            case + case,
            case[:-1] + [EMPTY],
            case[:-1] + [IGNORED],
        ):
            with self.assertRaises(AssertionError):
                parse(*rows)

    def test_similar_test_names_are_not_equivalent(self):
        data = parse(HEADER, "running 1 test", "test unit::exact_suffix ... ok", PASSED)
        self.assertEqual(data["counts"], {"not_observed": 2})
