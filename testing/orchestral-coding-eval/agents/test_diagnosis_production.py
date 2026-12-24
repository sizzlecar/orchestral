import unittest

from diagnosis_production import MARK, production
from diagnosis_production_audit import inspect_suite


class ProductionReplayTest(unittest.TestCase):
    def test_restore_original_tests_only(self):
        start = "fn value() {}\n" + MARK + "\n#[test] fn before() {}\n}"
        changed = "fn value(i: i32) {}\n" + MARK + "\n#[test] fn after() {}\n}"
        self.assertEqual(
            production(start, changed),
            (start.replace("value()", "value(i: i32)"), True),
        )
        self.assertEqual(production(start, start), (start, False))
        for malformed in (
            start + MARK,
            "#[test] fn extra() {}" + start,
            "fn only() {}",
            start.replace("mod tests", "mod elsewhere"),
        ):
            with self.assertRaises(ValueError):
                production(start, malformed)

    def test_inventory_including_exit_and_summary(self):
        text = (
            "running 2 tests\n"
            "test lib::a ... ok\n"
            "test lib::b ... FAILED\n"
            "test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.5s\n"
        )
        target = {"lib::a", "lib::b"}
        receipt = {"exit": 101, "failed": ["lib::b"]}
        inspect_suite(text, target, receipt)
        for wrong in (
            text.replace("lib::a", "lib::b"),
            text.replace("running 2", "running 1"),
            text.replace(" ... ok", " ... ignored"),
            text.replace("1 passed", "2 passed"),
            text + text,
            text.replace("lib::a", "lib::a_extra"),
        ):
            with self.assertRaises(ValueError):
                inspect_suite(wrong, target, receipt)
        for key, value in (("exit", 0), ("failed", []), ("failed", ["lib::a"])):
            with self.assertRaises(ValueError):
                inspect_suite(text, target, {**receipt, key: value})
