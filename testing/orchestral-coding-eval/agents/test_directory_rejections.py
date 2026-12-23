import unittest
from collections import Counter

from action_trace import Action
from directory_rejections import diagnose


class DirectoryRejections(unittest.TestCase):
    def test_sibling_launch_cannot_count_as_a_retry(self):
        actions = [
            Action(
                "exec_command",
                {"cmd": "read", "workdir": "typo"},
                1,
                result={"code": "exec_workdir_invalid"},
                error=True,
            ),
            Action(
                "exec_command", {"cmd": "read"}, 1, result={"exit_code": 0}, error=False
            ),
            Action("file_read", {}, 2, result={"workspace": "project"}, error=False),
            Action(
                "exec_command",
                {"cmd": "other", "workdir": "project"},
                3,
                result={"alive": True},
                error=False,
            ),
        ]
        counts = Counter()
        (row,) = diagnose(actions, counts, Counter())
        self.assertEqual(counts, {"exact": 1, "other": 1, "omitted": 1})
        self.assertFalse(row["same_command"])
        self.assertFalse(row["omitted"])
        self.assertFalse(row["exit_zero"])
        self.assertTrue(row["changed_directory"])

    def test_multiple_roots_and_multiple_retries_are_ambiguous(self):
        actions = [
            Action("file_read", {}, 1, result={"workspace": "first"}, error=False),
            Action("text_search", {}, 1, result={"workspace": "second"}, error=False),
            Action(
                "exec_command",
                {"workdir": "first"},
                2,
                result={"code": "exec_workdir_invalid"},
                error=True,
            ),
            Action("exec_command", {}, 3, error=False),
            Action("exec_command", {}, 3, error=False),
        ]
        counts = Counter()
        (row,) = diagnose(actions, counts, Counter())
        self.assertEqual(row["next_commands"], 2)
        self.assertNotIn("same_command", row)
        self.assertEqual(counts, {"unresolved": 1, "omitted": 2})

    def test_rejected_edit_followed_by_mixed_batch_and_distinct_observation(self):
        actions = [
            Action(
                "apply_patch",
                {},
                2,
                result={
                    "code": "patch_conflict",
                    "message": "update hunk 2 did not match the current file",
                },
                error=True,
            ),
            Action("file_edit", {}, 2, error=False),
            Action("file_read", {}, 3, error=False),
            Action("text_search", {}, 3, error=False),
            Action("file_edit", {}, 5, error=False),
            Action("file_write", {}, 5, error=True),
        ]
        patches = Counter()
        (row,) = diagnose(actions, Counter(), patches)
        self.assertEqual(patches, {"no_match": 1})
        self.assertEqual(row["next_edits"], 2)
        self.assertEqual(row["intervening_batches"], 1)
        self.assertFalse(row["next_edits_accepted"])

    def test_missing_outcome_cannot_count_as_success(self):
        with self.assertRaises(ValueError):
            list(diagnose([Action("apply_patch", {}, 1)], Counter(), Counter()))

    def test_read_and_edit_evidence_must_match_the_reported_file(self):
        actions = [
            Action(
                "apply_patch",
                {},
                1,
                result={
                    "code": "patch_conflict",
                    "message": "'source': update hunk 1 did not match the current file",
                },
                error=True,
            ),
            Action("file_read", {"path": "source"}, 2, error=False),
            Action("file_read", {"path": "other"}, 2, error=False),
            Action(
                "file_edit", {}, 3, result={"changes": [{"path": "other"}]}, error=False
            ),
            Action(
                "file_edit",
                {},
                4,
                result={"changes": [{"path": "source"}]},
                error=False,
            ),
        ]
        (row,) = diagnose(actions, Counter(), Counter())
        self.assertEqual(row["same_file_reads"], 1)
        self.assertFalse(row["same_file_changed"])
