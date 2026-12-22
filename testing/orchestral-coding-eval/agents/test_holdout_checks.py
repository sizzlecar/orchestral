import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from holdout_checks import outcomes, overlay


class HoldoutChecksTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.base = Path(folder.name).resolve()
        self.root = self.base / "workspace"
        self.turn = self.base / "turn-2"
        self.root.mkdir()
        (self.turn / "files").mkdir(parents=True)
        self.entry = {"mode": 0o644, "sha256": hashlib.sha256(b"new").hexdigest()}

    def apply(self, path):
        (self.turn / "delta.json").write_text(json.dumps({path: self.entry}))
        return overlay(self.root, self.turn)

    def test_replay_from_evidence_refuses_altered_file(self):
        source = self.turn / "files/module.py"
        source.write_bytes(b"new")
        self.assertEqual(self.apply("module.py"), ["module.py"])
        source.write_bytes(b"edited")
        with self.assertRaises(ValueError):
            self.apply("module.py")
        self.assertEqual((self.root / "module.py").read_bytes(), b"new")

    def test_reject_paths_and_links_outside_original_tree(self):
        (self.root / "escape").symlink_to(self.base)
        (self.turn / "files" / "alias").symlink_to(self.base)
        for path in ("../external", "/tmp/external", "escape/a", "alias/a", "./module"):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.apply(path)

    def test_xml_skips_and_ambiguous_case_names_do_not_pass(self):
        report = self.base / "results.xml"
        case = '<testcase name="edge" classname="math"><skipped/></testcase>'
        report.write_text("<testsuite>" + case + "</testsuite>")
        self.assertEqual(outcomes(report), {"math::edge": "skipped"})
        report.write_text("<testsuite>" + case + case + "</testsuite>")
        with self.assertRaises(ValueError):
            outcomes(report)
