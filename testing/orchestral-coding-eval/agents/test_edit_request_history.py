import unittest

from action_trace import Action
from edit_request_history import common, observe


def record(*names):
    return {"reserved_usd": 0.01, "calls": list(names)}


class EditHistoryTest(unittest.TestCase):
    def test_failure_and_success_together_are_one_failed_request(self):
        actions = [
            Action("file_edit", {}, 0, 0, error=False),
            Action("apply_patch", {}, 0, 0, {"code": "patch_conflict"}, True),
            Action("file_read", {}, 1, 1, error=False),
            Action("file_edit", {}, 2, 2, error=False),
        ]
        rows = [
            record("file_edit", "apply_patch"),
            record("file_read"),
            record("file_edit"),
        ]
        counts, tools = observe(rows, actions)
        self.assertEqual(counts["first_with_error"], 1)
        self.assertEqual(counts["edit_requests"], 2)
        self.assertEqual(counts["later_edit_gap"], 2)
        self.assertEqual(counts["next_edit_all_ok"], 1)
        self.assertEqual(tools["mixed"]["first_requests"], 1)
        self.assertEqual(tools["apply_patch"]["first_error_patch_conflict"], 1)
        self.assertEqual(tools["file_edit"]["calls"], 2)
        self.assertEqual(tools["file_edit"]["first_requests"], 0)

    def test_late_unmatched_action_invalidates_turn(self):
        with self.assertRaisesRegex(ValueError, "incomplete"):
            observe(
                [record("edit"), record("read")], [Action("edit", {}, 0, 0, error=True)]
            )

    def test_final_error_is_not_a_retry(self):
        totals, _ = observe([record("edit")], [Action("edit", {}, 0, 0, error=True)])
        self.assertEqual(totals["with_error"], 1)
        self.assertEqual(totals["with_later_edit"], 0)

    def test_no_edit_is_distinct_from_a_success(self):
        totals, _ = observe([record("bash")], [Action("bash", {}, 0, 0, error=False)])
        self.assertEqual(totals["turns_with_edits"], 0)
        triplets = {
            ("x", 1, 1): {"orch": 0, "pi": 1, "opencode": 0},
            ("x", 1, 2): {"orch": 1},
            ("x", 2, 1): {"pi": 0, "opencode": 1},
        }
        self.assertEqual(
            common(triplets), {"turns": 1, "orch": 0, "pi": 1, "opencode": 0}
        )
