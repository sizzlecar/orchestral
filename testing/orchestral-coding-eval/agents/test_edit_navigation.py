import unittest

from action_trace import Action
from edit_navigation import navigation


def edit(name="file_edit"):
    return Action(
        name,
        {},
        0,
        result={"changes": [{"path": "a", "review_lines": [2, 4]}]},
        error=False,
    )


def read(path="a", offset=4):
    return Action("file_read", {"path": path, "offset": offset}, 1)


def count(*batches):
    return navigation((None, None, batch) for batch in batches)


class NavigationTests(unittest.TestCase):
    def test_same_exchange_cannot_use_an_offset(self):
        result = count([edit(), read()], [read("b"), read(offset=5)], [read()])
        self.assertEqual(result["file_read"], 3)
        self.assertEqual(result["same_path_file_read"], 2)
        self.assertEqual(result["matching_offset"], 1)

    def test_noop_or_failed_edit_does_not_create_an_anchor(self):
        failed = edit()
        failed.error = True
        noop = Action("file_edit", {}, 0, result={"changes": []}, error=False)
        result = count([failed, noop], [read()])
        self.assertEqual(result["success"], 1)
        self.assertEqual(result["changed"], 0)
        self.assertEqual(result["file_read"], 0)

    def test_patch_invalidates_positions(self):
        result = count([edit()], [edit("apply_patch")], [read()])
        self.assertEqual(result["same_path_file_read"], 1)
        self.assertEqual(result["matching_offset"], 0)

    def test_distinguish_search_scopes_and_leading_shell_words(self):
        result = count(
            [edit()],
            [
                Action("text_search", {"include": "a"}, 1),
                Action("text_search", {"path": "b"}, 1),
                Action("exec_command", {"cmd": "git diff && cargo test"}, 1),
            ],
        )
        self.assertEqual(result["text_search"], 2)
        self.assertEqual(result["same_include_text_search"], 1)
        self.assertEqual(result["same_path_text_search"], 0)
        self.assertEqual(result["starts_git"], 1)
        self.assertEqual(result["starts_cargo"], 0)
