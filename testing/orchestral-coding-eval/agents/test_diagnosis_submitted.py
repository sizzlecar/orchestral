"""An unchanged red test and a broken submitted implementation cannot prove sensitivity."""

import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires the evaluation virtualenv")

from diagnosis_submitted import DEFECT, GOOD, MARK, TARGETS, variants

ORIGINAL = TARGETS["D10"].split("::")[-1]
OLD = f"\n#[test]\nfn {ORIGINAL}() {{}}\n"
ADDED = "\n#[test]\nfn distinguishes_outcomes() {}\n"


class SubmittedTests(unittest.TestCase):
    def test_identical_tests_across_three_implementations(self):
        faulty = DEFECT + MARK + OLD + "}"
        body = ADDED + OLD + "}"
        broken = 'compile_error!("must stay isolated");' + MARK + body
        modules, added = variants(faulty, broken)
        self.assertEqual(added, ["verify::tests::distinguishes_outcomes"])
        self.assertEqual(modules["submitted"], broken)
        self.assertEqual(modules["healthy"], GOOD + MARK + body)
        self.assertEqual(modules["faulty"], DEFECT + MARK + body)

    def test_rejects_duplicate_or_missing_targets_and_ambiguous_boundary(self):
        faulty = DEFECT + MARK + OLD + "}"
        self.assertEqual(variants(faulty, faulty)[1], [])
        for body in (ADDED, OLD + OLD, ADDED + ADDED + OLD, OLD + MARK):
            with self.assertRaises(ValueError):
                variants(faulty, GOOD + MARK + body + "}")
        for prefix in ("", DEFECT + DEFECT):
            with self.assertRaises(ValueError):
                variants(prefix + MARK + OLD + "}", faulty)
