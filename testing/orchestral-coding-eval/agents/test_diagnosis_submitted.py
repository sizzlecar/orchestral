"""An unchanged red test and a broken submitted implementation cannot prove sensitivity."""

import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires the evaluation virtualenv")

from candidate_diagnosis_audit import detection
from candidate_diagnosis_screen import EXTRA, control, outside_review
from diagnosis_mutation import DELEGATE, HEADER, failed_assertions, mutate
from diagnosis_submitted import DEFECT, GOOD, MARK, TARGETS, variants
from exercises import practice
from rust_checks import EXPECTED

ORIGINAL = TARGETS["D10"].split("::")[-1]
OLD = f"\n#[test]\nfn {ORIGINAL}() {{}}\n"
ADDED = "\n#[test]\nfn distinguishes_outcomes() {}\n"


class SubmittedTests(unittest.TestCase):
    def test_out_of_scope_delta_stays_pending_without_following_links(self):
        source = practice.TASKS["D09"]["edits"][0][0]
        self.assertFalse(outside_review("D09", {source: {}}))
        link = {"link": "/outside"}
        self.assertTrue(outside_review("D09", {source: {}, "other/link": link}))
        self.assertTrue(outside_review("D09", {"other/link": link}))
        with self.assertRaisesRegex(ValueError, "invalid patch"):
            outside_review("D09", {"../other": link})

    def test_independent_controls_must_fail_on_seed_and_pass_on_reference(self):
        for name, failure in TARGETS.items():
            original = {"failed": [failure]}
            extended = {"failed": sorted([failure, EXTRA[name]])}
            passed = {"failed": []}
            seeded = {"original": original, "extended": extended}
            healthy = {"original": passed, "extended": passed}
            control(name, "seeded", seeded)
            control(name, "healthy", healthy)
            with self.assertRaises(ValueError):
                control(name, "healthy", seeded)
            with self.assertRaises(ValueError):
                control(name, "seeded", healthy)
            with self.assertRaises(ValueError):
                control(name, "seeded", {"original": original, "extended": original})

    def test_archive_suite_requires_both_original_tests_and_uses_its_own_module(self):
        case = practice.TASKS["D09"]
        _, good, defect = case["edits"][0]
        names = sorted(
            n.split("::")[-1] for n in EXPECTED if n.startswith("report::tests::")
        )
        self.assertEqual(len(names), 2)
        original = "".join(f"\n#[test]\nfn {name}() {{}}\n" for name in names)
        faulty = defect + MARK + original + "}"
        submitted = good + MARK + original + ADDED + "}"
        modules, added = variants(faulty, submitted, task=case)
        self.assertEqual(modules["healthy"], submitted)
        self.assertEqual(modules["faulty"], defect + MARK + original + ADDED + "}")
        self.assertEqual(added, ["report::tests::distinguishes_outcomes"])
        for name in names:
            with self.assertRaisesRegex(ValueError, "missing"):
                variants(faulty, submitted.replace(name, "replaced"), task=case)

    def test_only_new_assertions_on_faulty_implementation_count(self):
        def measure(submitted, good, defective):
            return detection(
                {
                    "submitted": {"failed": submitted},
                    "healthy": {"failed": good},
                    "faulty": {"failed": defective},
                },
                ["new"],
            )

        self.assertEqual(measure([], [], ["old"]), [])
        self.assertEqual(measure([], [], ["old", "new"]), ["new"])
        self.assertIsNone(measure([], [], None))
        self.assertIsNone(measure([], ["new"], ["new"]))
        self.assertIsNone(measure(["new"], [], ["new"]))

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

    def test_control_changes_only_the_classifier_and_retains_test_body(self):
        body = " implementation() }"
        tests = OLD + ADDED + "}"
        source = HEADER + body + MARK + tests
        modified = mutate(source)
        self.assertTrue(modified.endswith(body + MARK + tests))
        self.assertEqual(modified.count(DELEGATE), 2)
        self.assertIn("if observed.process.success()", modified)
        self.assertIn("observed.missing_tests.clear();", modified)
        for broken in [HEADER + source, source.replace(HEADER, ""), source + DELEGATE]:
            with self.assertRaises(ValueError):
                mutate(broken)

    def test_supplement_requires_exact_failed_test_and_assertion(self):
        name = "verify::tests::distinguishes_outcomes"
        text = (
            f"test {name} ... FAILED\n"
            f"thread '{name}' (817) panicked at src/lib.rs:2:4:\n"
            "assertion failed: observed\n"
            "test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 11 filtered out;\n"
        )
        self.assertEqual(failed_assertions(101, text, [name]), [name])
        for changed in [
            text.replace("assertion failed", "unrelated error"),
            text.replace("thread '" + name + "'", "thread 'unrelated'"),
            text.replace("1 failed", "0 failed"),
            "error: could not compile",
        ]:
            with self.assertRaises(ValueError):
                failed_assertions(101, changed, [name])
