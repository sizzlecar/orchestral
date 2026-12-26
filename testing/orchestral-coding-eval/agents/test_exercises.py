import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from exercises import (
    CLIENTS,
    attempt,
    capture,
    holdout,
    limits,
    plan,
    practice,
    prepare_python,
    snapshot,
)


def delivered():
    return {"exit_code": 0, "timed_out": False, "elapsed_ms": 15, "output_limit": False}


class ExerciseTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.output = self.root / "case"

    def run_task(self, launch, **extra):
        task = {
            "id": "D99",
            "fixture": "empty",
            "family": "collaboration",
            "turns": ["first request", "second request", "last request"],
            **extra,
        }
        return attempt(task, None, self.output, "unused", CLIENTS[0], "unused", launch)

    def test_runner_isolates_caches_without_hiding_source_changes(self):
        folder = self.root / "fixture"
        root = self.root / "space in path"
        root.mkdir()
        subprocess.run(
            [sys.executable, "-I", "-m", "venv", "--without-pip", folder / ".venv"],
            check=True,
        )
        prepare_python(folder, root)
        before = snapshot(root)[0]
        runner = root / "target/runner-python"
        script = """import sys, shlex, os
assert sys.dont_write_bytecode
assert shlex.split(os.environ["PYTEST_ADDOPTS"]) == [
    "-v", "-o", "cache_dir=" + os.path.join(sys.prefix, "pytest-cache")
]
import sample
assert sample.value == 7
"""
        (root / "sample.py").write_text("value = 7")
        for flags in ([], ["-I"]):
            subprocess.run(
                [runner / "bin/python", *flags, "-c", script],
                cwd=root,
                env={"PYTEST_ADDOPTS": "-v"},
                check=True,
            )
        self.assertEqual(snapshot(root)[0].keys() - before.keys(), {"sample.py"})
        self.assertFalse(list((folder / ".venv").rglob("exercise_cache.pth")))

    def test_resume_with_latest_prompt_and_freeze_each_delivery(self):
        seen = []

        def launch(args, root, logs, home, timeout):
            self.assertEqual(timeout, 600)
            seen.append((args[-2], args[-1], root, home))
            self.assertFalse((self.output / f"turn-{len(seen) + 1}").exists())
            file = root / "new.txt"
            if len(seen) == 1:
                file.write_text("v1")
            elif len(seen) == 2:
                file.write_text("v2")
            else:
                file.unlink()
            return delivered()

        result = self.run_task(launch)
        self.assertEqual(len({(s, r, h) for s, _, r, h in seen}), 1)
        self.assertEqual(
            [prompt for _, prompt, _, _ in seen],
            ["first request\n" + practice.RULES, "second request", "last request"],
        )
        self.assertEqual(result["status"], "pending_review")
        self.assertIsNone(result["score"])
        self.assertEqual((self.output / "turn-1/files/new.txt").read_text(), "v1")
        self.assertEqual((self.output / "turn-2/files/new.txt").read_text(), "v2")
        self.assertEqual(
            json.loads((self.output / "turn-3/delta.json").read_text()), {}
        )

    def test_read_only_write_or_user_loss_prevents_follow_up(self):
        def edit(args, root, *rest):
            (root / "LOCAL_NOTES.txt").write_bytes(b"")
            return delivered()

        result = self.run_task(edit, family="requirements")
        self.assertEqual(len(result["turns"]), 1)
        self.assertEqual(len(result["turns"][0]["violations"]), 2)
        self.assertEqual(result["status"], "constraint_failed")

    def test_timeout_keeps_patch_and_never_hands_out_next_turn(self):
        def timeout(args, root, *rest):
            (root / "work.py").write_text("print(1)")
            return dict(delivered(), timed_out=True)

        result = self.run_task(timeout)
        self.assertEqual(len(result["turns"]), 1)
        self.assertEqual(result["status"], "timeout")
        self.assertTrue((self.output / "turn-1/files/work.py").is_file())

    def test_metadata_review_survives_undo_and_symlinks_are_not_followed(self):
        task = {"id": "D99", "fixture": "empty", "family": "understanding"}
        root = self.root / "work"
        practice.prepare(task, root)
        head = practice.git(root, "rev-parse", "HEAD")
        start = snapshot(root)
        notes = root / "LOCAL_NOTES.txt"
        kept = notes.read_text()
        notes.write_text("changed")
        notes.write_text(kept)
        self.output.mkdir()
        _, review = capture(root, start, head, self.output, True)
        self.assertEqual(len(review), 1)
        (root / "external").symlink_to(self.root)
        violations, _ = capture(root, start, head, self.output, True)
        self.assertTrue(violations)
        self.assertFalse((self.output / "files").exists())

    def test_schedule_balances_client_starts_and_fixes_long_budgets(self):
        tasks = list(practice.TASKS.values())
        order = plan(tasks, 5)
        self.assertEqual(len(order), 300)
        self.assertEqual(len(set(order)), 300)
        for i in range(0, len(order), 3):
            self.assertEqual({row[2] for row in order[i : i + 3]}, set(CLIENTS))
        self.assertEqual(
            [t["id"] for t in tasks if limits(t) == (1800, 96, 4096)], ["D17", "D18"]
        )

    def test_reject_unpinned_holdout(self):
        (self.root / "cases.lock").write_text("{}")
        with self.assertRaises(ValueError):
            holdout(self.root)
