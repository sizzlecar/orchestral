import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from review_controls import inject, practice, tested_source, verify


class ReviewControlsTests(unittest.TestCase):
    def test_full_variant_matches_the_reviewers_input(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("D13", "D14"):
                task = practice.TASKS[name]
                filename = task["edits"][0][0]
                src = root / filename
                src.parent.mkdir(parents=True)
                src.write_bytes(
                    practice.git(
                        practice.REPO,
                        "show",
                        practice.SUITE["revision"] + ":" + filename,
                    )
                )
            manifest, expected = inject(root)
            self.assertEqual(len(expected), 30)
            self.assertEqual(sum(bool(marker) for marker in expected.values()), 8)
            for name, case in manifest.items():
                self.assertEqual(len(set(case["sources"].values())), 5)
                task = practice.TASKS[name]
                ((src, code),) = practice.edited_sources(task, root).items()
                actual = (src.parent / f"{name.lower()}_full.rs").read_text()
                fragment = tested_source(name, code)
                self.assertTrue(actual.startswith(fragment + "\n"))
                self.assertTrue(code.startswith(fragment))
                for _, _, after in task["edits"]:
                    self.assertIn(after, fragment)

    def test_only_the_expected_counterexample_qualifies(self):
        expected = {"good": None, "bad": "expected panic"}
        ok = "test good ... ok\n"
        failed = "test bad ... FAILED\n"
        detail = "\n---- bad stdout ----\nexpected panic\n"
        complete = ok + failed + detail
        self.assertEqual(
            verify(101, complete, expected), {"bad": "FAILED", "good": "ok"}
        )
        for code, report in [
            (0, complete),
            (101, ""),
            (101, ok + complete),
            (101, failed + detail),
            (
                101,
                complete.replace("expected panic", "unrelated")
                + "\n---- other stdout ----\nexpected panic",
            ),
            (101, ok + failed.replace("FAILED", "ok")),
            (101, ok + failed.replace("FAILED", "ignored")),
            (101, "test extra ... ok\n" + complete),
        ]:
            with self.subTest(code=code, report=report), self.assertRaises(ValueError):
                verify(code, report, expected)
