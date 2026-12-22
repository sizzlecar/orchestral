import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from workspace_trace import SCRATCH, WorkspaceTrace


@unittest.skipUnless(sys.platform == "darwin", "native macOS runner")
class WorkspaceTraceTests(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root = Path(d.name).resolve()
        for name in SCRATCH:
            (self.root / name).mkdir()
        self.src = self.root / "src"
        self.src.mkdir()
        self.user = self.src / "用户.txt"
        self.user.write_bytes(b"original")

    def test_reads_and_scratch_activity_do_not_trigger(self):
        with WorkspaceTrace(self.root) as trace:
            self.user.read_bytes()
            for name in SCRATCH:
                path = self.root / name / "temporary"
                path.touch()
                path.unlink()
            receipt = trace.finish()
            self.assertEqual(receipt["events"], [])
            self.assertEqual(receipt["enrolled"], 6)
            with self.assertRaises(RuntimeError):
                trace.finish()

    def test_write_then_undo_is_observable(self):
        with WorkspaceTrace(self.root) as trace:
            self.user.write_bytes(b"modified")
            self.user.write_bytes(b"original")
            (event,) = trace.finish()["events"]
            self.assertEqual(event["path"], "src/用户.txt")
            self.assertIn("WRITE", event["flags"])

    def test_create_unlink_even_in_root_or_new_subdir(self):
        with WorkspaceTrace(self.root) as trace:
            child = self.root / "temporary"
            child.mkdir()
            (child / "file").touch()
            (child / "file").unlink()
            child.rmdir()
            scratch = self.src / "file"
            scratch.touch()
            scratch.unlink()
            events = trace.finish()["events"]
            self.assertEqual([e["path"] for e in events], [".", "src"])

    def test_swaps_and_runtime_directory_replacement(self):
        with WorkspaceTrace(self.root) as trace:
            copy = self.src / "copy"
            copy.write_bytes(b"original")
            copy.replace(self.user)
            (self.root / "target").rename(self.root / "old")
            events = {e["path"]: e["flags"] for e in trace.finish()["events"]}
            self.assertIn("DELETE", events["src/用户.txt"])
            self.assertIn("RENAME", events["target"])

    def test_symlinks_are_not_followed(self):
        link = self.root / "link"
        link.symlink_to("nonexistent")
        with WorkspaceTrace(self.root) as trace:
            link.unlink()
            self.assertIn("link", [e["path"] for e in trace.finish()["events"]])
        (self.root / "target").rmdir()
        (self.root / "target").symlink_to(self.src)
        with self.assertRaises(ValueError), WorkspaceTrace(self.root):
            self.fail()

    def test_cannot_register_all_files_is_not_a_clean_turn(self):
        with (
            patch("workspace_trace.os.open", side_effect=OSError("limit")),
            self.assertRaises(OSError),
            WorkspaceTrace(self.root),
        ):
            self.fail()
