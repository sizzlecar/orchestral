import unittest

from action_trace import Action
from edit_groups import atomic, compare, groups


def change(old, new):
    return {"old_text": old, "new_text": new}


def edit(start, old="a", new="x", path="file", workspace="primary", error=False):
    return Action(
        "file_edit",
        {"path": path, "workspace": workspace, **change(old, new)},
        start,
        start,
        error=error,
    )


class EditGroups(unittest.TestCase):
    def test_counts_chains_once_and_never_crosses_workspace_or_failed_edit(self):
        actions = [
            edit(1),
            edit(2),
            edit(3),
            edit(4, workspace="other"),
            edit(5, error=True),
            edit(6),
            edit(7, path="another"),
            edit(8, path="another"),
        ]
        self.assertEqual(list(groups(actions)), [("file", 0, 3), ("another", 6, 8)])

    def test_parallel_exchange_cannot_join_neighboring_edits(self):
        actions = [edit(1), edit(2), edit(2), edit(3)]
        self.assertFalse(list(groups(actions)))

    def test_disjoint_original_spans_can_be_applied_in_reverse_order(self):
        actions = [edit(1, "猫", ""), edit(2, "Ω", "λ")]
        states = {0: "Ω.猫", 1: "Ω.", 2: "λ."}
        self.assertEqual(compare(actions, 0, 2, states)["status"], "identical")
        with self.assertRaises(ValueError):
            compare(actions, 0, 2, {**states, 1: "Ω"})

    def test_ambiguous_or_dependent_edits_are_not_merged(self):
        self.assertEqual(atomic("aaa", [change("aa", "x")]), (None, "ambiguous"))
        self.assertEqual(
            atomic("abc", [change("ab", "x"), change("bc", "z")]), (None, "overlap")
        )
        result = compare(
            [edit(1, "abc", "x"), edit(2, "x", "z")], 0, 2, {0: "abc", 1: "x", 2: "z"}
        )
        self.assertEqual(result["status"], "missing")
