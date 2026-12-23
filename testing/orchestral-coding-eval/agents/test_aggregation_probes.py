import unittest

from aggregation_probes import failures, instrument

EXAMPLE = """fn summary() -> Value {
    let p95 = elapsed.first();
    json!({
        "repairs_verified": report.attempts.iter().filter(|attempt| attempt.ok).count(),
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn check() { let p95 = elapsed.first(); }
}
"""


class AggregationProbes(unittest.TestCase):
    def test_preserves_the_submitted_tests_and_binds_verified_to_the_same_attempt(self):
        result = instrument(EXAMPLE)
        self.assertEqual(
            result.split("#[cfg(test)]")[1], EXAMPLE.split("#[cfg(test)]")[1]
        )
        self.assertIn("report.attempts.iter().any(|attempt|", result)
        self.assertIn('attempt.status == "timeout" && attempt.ok', result)
        self.assertNotIn("__SUMMARY__", result)
        self.assertIn("elapsed.len() == 21", result)

    def test_rejects_unknown_layout_and_missing_tests(self):
        for variant in (
            EXAMPLE.split("#[cfg(test)]")[0],
            EXAMPLE.replace("attempt.ok", "true"),
            EXAMPLE.replace("    json!", "    json!({});\n    json!"),
        ):
            with self.assertRaises(ValueError):
                instrument(variant)

    def test_requires_the_full_test_inventory_and_a_failing_assertion(self):
        log = (
            "test a ... ok\ntest b ... FAILED\nassertion failed: x\n"
            "test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured;\n"
        )
        self.assertEqual(failures(101, log, {"a", "b"}), ["b"])
        for code, output in (
            (0, log),
            (101, log.replace("assertion", "overflow")),
            (101, log.replace("test b", "test a")),
            (101, log.replace("1 failed", "0 failed")),
            (101, log + log),
        ):
            with self.assertRaises(ValueError):
                failures(code, output, {"a", "b"})

    def test_unchanged_results_do_not_count_as_detection(self):
        log = "test a ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured;\n"
        self.assertEqual(failures(0, log, {"a"}), [])
        with self.assertRaises(ValueError):
            failures(0, log, {"a", "b"})
