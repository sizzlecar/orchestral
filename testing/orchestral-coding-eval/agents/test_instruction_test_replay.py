import tempfile
import unittest
from pathlib import Path

from instruction_test_replay import CLI, NESTED, additions, complete, resolve, select


class InstructionReviewTests(unittest.TestCase):
    def test_only_added_inline_and_nested_offline_tests(self):
        with tempfile.TemporaryDirectory() as base:
            old, new = Path(base) / "before", Path(base) / "after"
            paths = [CLI + p for p in ["src/cli.rs", NESTED, "tests/direct.rs"]]
            for p in paths:
                for root in (old, new):
                    (root / p).parent.mkdir(parents=True, exist_ok=True)
                    (root / p).write_text("#[test]\nfn retained() {}\n")
                with (new / p).open("a") as f:
                    f.write("#[tokio::test]\nasync fn added() {}\n")
            self.assertEqual(
                select(old, new, paths), {"lib": ["added"], "nested": ["added"]}
            )
            with self.assertRaises(ValueError):
                select(old, new, [CLI + "tests/another/module.rs"])
        with self.assertRaises(ValueError):
            additions("", "#[test] fn x() {}\n#[test] fn x() {}")

    def test_exact_target_cannot_match_other_or_ambiguous_test(self):
        entry = "project_instructions::new_case"
        text = entry + ": test\nanother::new_case_extra: test\n"
        self.assertEqual(resolve(["new_case"], text, "nested"), [entry])
        for listing in (
            "",
            "another::new_case: test\n",
            text + "another::new_case: test\n",
            text + text,
        ):
            with self.assertRaises(ValueError):
                resolve(["new_case"], listing, "nested")
        with self.assertRaises(ValueError):
            resolve(["new_case", "new_case"], text, "nested")

    def test_no_credit_for_empty_duplicate_wrong_or_ignored_test(self):
        log = "test a::b ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 9 filtered out\n"
        self.assertTrue(complete(0, log, ["a::b"]))
        self.assertFalse(complete(1, log, ["a::b"]))
        self.assertFalse(complete(0, log, ["a::c"]))
        self.assertFalse(complete(0, log + log, ["a::b"]))
        self.assertFalse(complete(0, "", []))
        self.assertFalse(complete(0, log.replace("0 ignored", "1 ignored"), ["a::b"]))
