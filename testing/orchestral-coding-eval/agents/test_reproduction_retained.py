import tempfile
import unittest
from pathlib import Path

from diagnosis_checks import CHECKS, verify
from exercises import save, snapshot
from reproduction_retained import MARK, restore, selected


class RetainedReplay(unittest.TestCase):
    def test_select_only_clean_runs_missing_retained_names(self):
        _, _, independent, retained = CHECKS["DR1"]

        def result(*passed, code=0):
            log = "".join(f"test {test} ... ok\n" for test in passed)
            return selected(verify(code, log, "DR1"), "DR1")

        self.assertTrue(result(independent))
        self.assertTrue(result(independent, retained[0]))
        self.assertFalse(result(*retained))
        self.assertFalse(result(independent, *retained))
        self.assertFalse(result(independent, code=101))
        self.assertFalse(result(independent, independent))

    def setup_tree(self, originals, edits):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        base = Path(tmp.name).resolve()
        root, turn = base / "source", base / "turn"
        files = turn / "files"
        for dest, content in [(root, originals), (files, edits)]:
            for key, code in content.items():
                p = dest / key
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(code)
        save(turn / "delta.json", snapshot(files)[0])
        return root, turn

    def test_inline_tests_are_restored_across_production_modules(self):
        old = "fn run() {}\n" + MARK + "\n    fn before() {}\n}\n"
        patch = old.replace("before", "after").replace("run", "fixed")
        keys = ["src/main.rs", "src/other.rs"]
        root, turn = self.setup_tree(
            dict.fromkeys(keys, old), dict.fromkeys(keys, patch)
        )
        self.assertEqual(set(restore(root, turn, Path(keys[0]))), set(keys))
        for key in keys:
            self.assertEqual((root / key).read_text(), old.replace("run", "fixed"))

    def test_external_module_preserves_original_tests_and_submitted_production(self):
        original = "fn run() {}\n#[cfg(test)]\nmod tests;\n"
        edited = original.replace("run", "fixed")
        test = "src/main/tests.rs"
        root, turn = self.setup_tree(
            {"src/main.rs": original, test: "old"}, {"src/main.rs": edited, test: "new"}
        )
        restore(root, turn, Path("src/main.rs"))
        self.assertEqual((root / test).read_text(), "old")
        self.assertEqual((root / "src/main.rs").read_text(), edited)

    def test_ambiguous_boundary_or_altered_evidence_fails_closed(self):
        old = "fn run() {}\n" + MARK + "\n    fn before() {}\n}\n"
        for code in (
            old + old,
            old + "fn after() {}\n",
            old.replace(MARK, "mod other {"),
        ):
            root, turn = self.setup_tree({"x.rs": old}, {"x.rs": code})
            with self.assertRaises(ValueError):
                restore(root, turn, Path("x.rs"))
        root, turn = self.setup_tree({"x.rs": old}, {"x.rs": old})
        (turn / "files/x.rs").write_text("changed")
        with self.assertRaisesRegex(ValueError, "digest"):
            restore(root, turn, Path("x.rs"))
