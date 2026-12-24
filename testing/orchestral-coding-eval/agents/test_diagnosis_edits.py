import unittest

from action_trace import Action
from diagnosis_edits import partition


class EditBatches(unittest.TestCase):
    def test_distinguish_batch_retries_and_tests(self):
        edit = Action("file_edit", {"path": "a"}, 1, error=False)
        bad = Action("file_edit", {"path": "b"}, 2, error=True)
        fixed = Action("file_edit", {"path": "b"}, 5, error=False)
        test = Action("exec_command", {"cmd": "cargo test -p test"}, 3, error=False)
        rows = [
            ("with_edit", {}, [edit]),
            ("with_edit", {}, [bad]),
            ("other", {}, [test]),
            ("poll_only", {}, []),
            ("with_edit", {}, [fixed, test]),
            ("other", {}, [test]),
        ]
        kinds, flags = partition(rows, [1, 5])
        self.assertEqual(
            kinds,
            {"failed_edit": 1, "direct_cargo_test": 1, "poll": 1, "successful_edit": 1},
        )
        self.assertEqual(flags["next_edit_after_failure"], 1)
        self.assertEqual(flags["next_edit_succeeded"], 1)
        self.assertEqual(flags["identical_failed_action_repeated"], 1)
        self.assertEqual(flags["edit_also_testing"], 1)
        with self.assertRaises(ValueError):
            partition(rows, [1, 2, 5])
        with self.assertRaises(ValueError):
            partition(rows, [])

    def test_mixed_edit_counts_once(self):
        ok = Action("apply_patch", {}, 1, error=False)
        bad = Action("file_edit", {}, 1, error=True)
        rows = [("with_edit", {}, [ok]), ("with_edit", {}, [ok, bad])]
        kinds, _ = partition(rows, [1, 2])
        self.assertEqual(kinds, {"mixed_edit": 1})
