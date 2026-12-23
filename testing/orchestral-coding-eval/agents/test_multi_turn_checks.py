import importlib.util
import tempfile
import unittest
from pathlib import Path

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires the evaluation virtualenv")

from exercises import save, sha
from multi_turn_checks import observations, validate_paths
from public_replay import original_trial


class MultiTurnTests(unittest.TestCase):
    def test_recovery_only_accepts_the_same_retained_trial_and_plan(self):
        with tempfile.TemporaryDirectory() as tmp:
            previous, current = [Path(tmp).resolve() / k for k in ("first", "second")]
            current.mkdir()
            (previous / "trial").mkdir(parents=True)
            save(previous / "plan.json", {"a": 1})
            save(
                current / "recovery.json",
                {
                    "pending": [1],
                    "original_plan": sha(previous / "plan.json"),
                },
            )
            folder = current / "trial"
            folder.symlink_to(previous / "trial")
            self.assertEqual(original_trial(current, folder, 0), previous / "trial")
            with self.assertRaises(ValueError):
                original_trial(current, folder, 1)
            alias = current / "alias"
            alias.symlink_to(previous / "trial")
            with self.assertRaises(ValueError):
                original_trial(current, alias, 0)
            save(previous / "plan.json", {"a": 2})
            with self.assertRaises(ValueError):
                original_trial(current, folder, 0)

    def test_missing_or_failed_intermediate_turn_is_not_completed(self):
        yes, no = {"verified": True}, {"verified": False}
        partial = observations(3, [yes, yes], True)
        self.assertEqual(partial["missing"], 1)
        self.assertFalse(partial["all_turns_verified"])
        self.assertFalse(partial["delivered_and_verified"])
        self.assertFalse(observations(3, [yes, no, yes], True)["all_turns_verified"])
        self.assertFalse(observations(3, [yes] * 3, False)["delivered_and_verified"])
        self.assertTrue(observations(3, [yes] * 3, True)["delivered_and_verified"])
        for invalid in ([], [yes] * 4):
            with self.assertRaises(ValueError):
                observations(3, invalid, False)

    def test_replay_does_not_include_build_hooks_or_changed_fixtures(self):
        folder = "testing/orchestral-coding-eval/"
        validate_paths([folder + "src/main.rs", "docs/guide.md"])
        for bad in (
            "Cargo.toml",
            "tasks.json",
            "build.rs",
            "src/../build.rs",
            "../guide.md",
        ):
            with self.assertRaises(ValueError):
                validate_paths([folder + bad])
