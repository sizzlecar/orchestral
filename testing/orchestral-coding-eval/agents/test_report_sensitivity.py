import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

from report_sensitivity import FILTER, ORACLE, SWITCH, instrument, verify_run


class SensitivityTests(unittest.TestCase):
    def test_preserves_existing_rank_and_submitted_tests(self):
        legacy = "let rank = (elapsed.len() * 95).div_ceil(100);\n"
        tests = "#[cfg(test)]\nmod tests { /* 95 " + FILTER + " */ }"
        source = legacy + FILTER + "\npercentile(95)\n" + tests
        changed = instrument(source)
        self.assertTrue(changed.startswith(legacy))
        self.assertTrue(changed.endswith(tests))
        self.assertEqual(changed.count(SWITCH), 2)
        for invalid in (
            source + SWITCH,
            FILTER + source,
            "95\n" + source,
            source.replace(legacy, ""),
        ):
            with self.assertRaises(ValueError):
                instrument(invalid)

    def test_requires_passing_control_and_rejects_missing_duplicate_or_wrong_test(self):
        output = f"test {ORACLE} ... ok\ntest check ... ok\n"
        self.assertEqual(verify_run(0, output, {ORACLE, "check"}, "control"), [])
        for text in (
            output + output,
            output.replace("check", "different"),
            output.splitlines()[0],
        ):
            with self.assertRaises(ValueError):
                verify_run(0, text, {ORACLE, "check"}, "control")
        with self.assertRaises(ValueError):
            verify_run(0, output, {ORACLE, "check"}, "maximum")

    def test_separates_independent_detection_from_candidate_assertions(self):
        def failure(name):
            return f"\n---- {name} stdout ----\nthread panicked at source.rs\nassertion failed\n"

        observed = f"test {ORACLE} ... FAILED\ntest check ... ok\n" + failure(ORACLE)
        expected = {ORACLE, "check"}
        self.assertEqual(verify_run(101, observed, expected, "timeout"), [])
        both = observed.replace("check ... ok", "check ... FAILED") + failure("check")
        self.assertEqual(verify_run(101, both, expected, "timeout"), ["check"])
        for status, text in [
            (0, both),
            (101, both.replace("assertion failed", "unrelated failure")),
            (101, observed.replace("check ... ok", "check ... FAILED")),
        ]:
            with self.assertRaises(ValueError):
                verify_run(status, text, expected, "timeout")
