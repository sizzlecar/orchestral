"""Local filesystem controls for the DevAudit endpoint inventory."""

import json
import os
import tempfile
import unittest
from pathlib import Path

from scratch_residue import compare, snapshot


class ResidueTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve() / "workspace"
        self.root.mkdir()

    def write(self, name, body="private contents"):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body)
        return path

    def test_changed_source_and_leftover_fixtures(self):
        self.write("LOCAL_NOTES.txt")
        src = self.write("src/main.rs", "old")
        self.write("obsolete")
        before = snapshot(self.root)
        src.write_text("new")
        (self.root / "obsolete").unlink()
        self.write("tests/commands.rs")
        base = ".orchestral/repro"
        for folder in ("main", "one", "two", "three"):
            self.write(f"{base}/{folder}/AGENTS.md")
        report = compare(before, snapshot(self.root))
        self.assertEqual(report["modified"], ["src/main.rs"])
        self.assertEqual(report["removed"], ["obsolete"])
        self.assertEqual(report["added"][-2:], ["tests", "tests/commands.rs"])
        self.assertEqual(len(report["orchestral_added"]), 9)
        self.assertNotIn(str(self.root), json.dumps(report))
        self.assertNotIn("private contents", json.dumps(report))
        for path in self.root.glob(f"{base}/*/AGENTS.md"):
            path.unlink()
        self.assertEqual(
            len(compare(before, snapshot(self.root))["orchestral_added"]), 5
        )

    def test_host_layout_does_not_hide_other_entries(self):
        before = snapshot(self.root)
        journal = ".orchestral/agent-journal"
        blobs = ".orchestral/artifacts"
        key = "a" * 64
        session = f"{journal}/sessions/{key}"
        for kind in ("run", "session", "effect", "generic-checkpoint"):
            self.write(f"{session}/{kind}-{key}.json")
        for path in (
            f"{session}/.writer.lock",
            f"{journal}/.gitignore",
            f"{blobs}/.gitignore",
            f"{blobs}/blob-{key}.data",
            f"{blobs}/blob-{key}.json",
            ".git/index",
            "target/output",
        ):
            self.write(path)
        self.assertEqual(before, snapshot(self.root))
        extra = [f"{session}/session-temp.json", f"{blobs}/temp", ".orchestral/custom"]
        for name in extra:
            self.write(name)
        self.assertEqual(compare(before, snapshot(self.root))["added"], sorted(extra))

    def test_symlinks_are_opaque_even_under_host_names(self):
        external = self.root.parent / "private"
        external.mkdir()
        (external / "hidden").write_text("do not include")
        for path in (".orchestral", "target", "alias"):
            (self.root / path).symlink_to(external)
        (self.root / "broken").symlink_to(external / "missing")
        before = snapshot(self.root)
        self.assertEqual(set(before), {".orchestral", "target", "alias", "broken"})
        self.assertNotIn(str(external), json.dumps(before))
        (external / "other").touch()
        self.assertEqual(before, snapshot(self.root))
        with self.assertRaises(OSError):
            snapshot(self.root / "alias")

    def test_special_files_and_new_empty_directories(self):
        before = snapshot(self.root)
        os.mkfifo(self.root / "pipe")
        (self.root / ".hidden").mkdir()
        after = snapshot(self.root)
        self.assertEqual(compare(before, after)["added"], [".hidden", "pipe"])
        reversed_order = dict(reversed(list(after.items())))
        report = compare(after, reversed_order)
        self.assertEqual(report["before_sha256"], report["after_sha256"])
