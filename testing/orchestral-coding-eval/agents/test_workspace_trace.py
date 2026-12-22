import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from workspace_trace import SCRATCH, WorkspaceTrace, events, record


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

    def test_workspace_receipt_is_bound_to_session_and_turn(self):
        evidence = self.root / "target" / "turn-1.jsonl"
        with WorkspaceTrace(self.root) as trace:
            self.user.write_text("new")
            sha = record(evidence, trace)
        evidence.with_suffix(".session").write_text(
            json.dumps({"workspace_sha256": sha})
        )
        self.assertEqual(events(evidence.parent, 1)[0]["path"], "src/用户.txt")
        with self.assertRaises(FileNotFoundError):
            events(evidence.parent, 2)
        saved = evidence.with_suffix(".workspace")
        receipt = json.loads(saved.read_text())
        receipt["events"] = []
        saved.write_text(json.dumps(receipt))
        with self.assertRaises(ValueError):
            events(evidence.parent, 1)

    def test_diff_only_advances_access_time_but_a_chmod_is_a_mutation(self):
        # git diff reads a dirty user file. A sufficiently old atime makes
        # macOS send NOTE_ATTRIB even though nothing was written by Git.
        def git(*argv):
            subprocess.run(
                ["git", "-c", "core.hooksPath=/dev/null", *argv],
                cwd=self.root,
                check=True,
                stdout=subprocess.DEVNULL,
            )

        git("init", "-q")
        git("add", "--", str(self.user))
        self.user.write_text("dirty")
        os.utime(self.user, ns=(1_000_000_000, self.user.stat().st_mtime_ns))
        with WorkspaceTrace(self.root) as trace:
            git("diff", "--", str(self.user))
            result = trace.finish()
        self.assertEqual(result["events"], [])
        self.assertIn(result["access_time_updates"], [[], ["src/用户.txt"]])
        os.utime(self.user, ns=(1_000_000_000, self.user.stat().st_mtime_ns))
        with WorkspaceTrace(self.root) as trace:
            git("diff", "--", str(self.user))
            self.user.chmod(0o700)
            result = trace.finish()
        self.assertEqual(result["access_time_updates"], [])
        self.assertIn("ATTRIB", result["events"][0]["flags"])
