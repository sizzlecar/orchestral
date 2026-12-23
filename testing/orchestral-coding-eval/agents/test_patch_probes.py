import unittest

from patch_probes import POSITION, SUCCESS, failures, instrument


class PatchProbes(unittest.TestCase):
    def test_only_the_production_function_changes(self):
        fragment = "    let trailing_newline = original.ends_with('\\n');\n"
        body = fragment + POSITION + "\n" + SUCCESS
        tests = "#[cfg(test)]\n" + body
        transformed = instrument(body + tests)
        self.assertTrue(transformed.endswith(tests))
        self.assertEqual(transformed.count('var("D08_FAULT")'), 1)
        with self.assertRaises(ValueError):
            instrument(body + body + tests)
        with self.assertRaises(ValueError):
            instrument(body)

    def test_failures_are_named_and_checked_individually(self):
        log = (
            "test a ... FAILED\ntest b ... FAILED\n"
            "---- a stdout ----\nassertion failed: empty\n\n"
            "---- b stdout ----\ncalled \u0060Result::unwrap_err()\u0060 on an \u0060Ok\u0060 value\n\n"
            "test result: FAILED. 0 passed; 2 failed; 0 ignored; 4 filtered out\n"
        )
        self.assertEqual(failures(101, log, {"a", "b"}), ["a", "b"])
        for invalid in (
            log.replace("assertion failed", "stack overflow"),
            log.replace("---- b stdout", "---- a stdout"),
            log.replace("test a", "test b"),
            log.replace("2 failed", "1 failed"),
            log + log,
        ):
            with self.assertRaises(ValueError):
                failures(101, invalid, {"a", "b"})
        with self.assertRaises(ValueError):
            failures(0, log, {"a", "b"})

    def test_passing_run_excludes_external_controls(self):
        log = "test a ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 4 filtered out\n"
        self.assertEqual(failures(0, log, {"a"}), [])
        with self.assertRaises(ValueError):
            failures(0, log, {"a", "b"})
