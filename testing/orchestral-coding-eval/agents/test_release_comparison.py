import json
import tempfile
import unittest
from pathlib import Path

from release_comparison import PREFIX, reconcile


class ReleaseComparisonTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        original = Path(__file__).resolve().parents[1] / "reports"
        self.expected = json.loads(
            (original / (PREFIX + "release-comparison.json")).read_bytes()
        )
        for name in self.expected["sources"]:
            (self.root / name).write_bytes((original / name).read_bytes())

    def change(self, study, edit):
        file = self.root / (PREFIX + study + ".json")
        obj = json.loads(file.read_bytes())
        edit(obj)
        file.write_text(json.dumps(obj))

    def test_recompute_and_keep_slow_attempt(self):
        computed = reconcile(self.root)
        self.assertEqual(computed, self.expected)
        self.assertEqual(computed["groups"]["first"]["arms"]["orch"]["ms"], 113790)
        self.assertEqual(computed["groups"]["repeat"]["arms"]["orch"]["ms"], 27413)

    def test_same_version_different_executable_rejected(self):
        self.change(
            "listener-required",
            lambda r: r["plan"]["principals"]["baseline"]["client"].update(
                sha256="0" * 64
            ),
        )
        with self.assertRaises(ValueError):
            reconcile(self.root)

    def test_missing_or_duplicate_attempt(self):
        for edit in (
            lambda r: r["rows"].pop(),
            lambda r: r["rows"].__setitem__(0, r["rows"][1]),
        ):
            with self.subTest(edit=edit):
                path = self.root / (PREFIX + "release-writing.json")
                initial = path.read_bytes()
                self.change("release-writing", edit)
                with self.assertRaises(ValueError):
                    reconcile(self.root)
                path.write_bytes(initial)

    def test_excluded_arm_still_reconciled(self):
        self.change(
            "listener-required", lambda r: r["rows"]["orch"]["usage"].update(usd=0.05)
        )
        with self.assertRaises(ValueError):
            reconcile(self.root)
