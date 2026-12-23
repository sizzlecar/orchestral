import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock

from classifier_compatibility import ORIGINAL, SIGNATURE, paired
from first_classifier import FILE, TEST, probe


class ClassifierReplayTests(unittest.TestCase):
    def setUp(self):
        self.tests = f"#[cfg(test)]\nmod tests {{\n#[test]\nfn {ORIGINAL}() {{}}\n}}\n"
        self.source = SIGNATURE + "\n    todo!()\n}\n" + self.tests

    def test_restore_preserves_test_code_and_other_fields(self):
        body = "    let missing_tests = expected.to_vec();\n"
        code, names = paired(self.source, body)
        self.assertEqual(names, [ORIGINAL])
        self.assertTrue(code.endswith(self.tests))
        self.assertEqual(code.count(body), 1)
        self.assertEqual(code.count("observed."), 1)
        self.assertIn("observed.missing_tests = missing_tests;", code)
        self.assertEqual(code.count(SIGNATURE), 1)

    def test_fail_closed_on_changed_layout_or_cross_module_calls(self):
        for text in [
            self.source.replace(ORIGINAL, "other"),
            self.source.replace("todo!()", "crate::verify::call()"),
            self.source + self.tests,
            self.source.replace("fn classify(", "fn renamed("),
        ]:
            with self.subTest(text=text), self.assertRaises(ValueError):
                paired(text, "")

    def test_first_proposal_requires_every_field_pair_and_consistent_verdict(self):
        out = (
            f"test {TEST} ... ok\n"
            "test verify::examine_selection ... ok\n"
            "test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured;\n"
        )
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / FILE).parent.mkdir(parents=True)
            runner = Mock(root=root)
            for observed in [
                "SELECTION_CHECK true true\n" * 5,
                "SELECTION_CHECK true true\n" * 7,
                "SELECTION_CHECK true true\n" * 5 + "SELECTION_CHECK false true\n",
            ]:
                runner.run.return_value = 0, out, observed
                with self.assertRaisesRegex(ValueError, "ambiguous"):
                    probe(runner, self.source, root / "diagnostic.log")
