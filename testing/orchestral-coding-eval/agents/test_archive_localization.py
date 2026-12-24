import unittest

from action_trace import Action
from archive_localization import result_text


class SearchObservations(unittest.TestCase):
    def test_retain_only_displayed_paths_and_previews(self):
        page = {
            "matches": [{"path": "src/p.rs", "line_number": 7, "preview": "shown"}],
            "refinement": "hidden",
        }
        action = Action("text_search", {"pattern": "query"}, 1, 1, page, False)
        self.assertEqual(result_text(action), "src/p.rs:7:shown")
        action.error = True
        self.assertEqual(result_text(action), "")
        action.error = False
        action.end = None
        self.assertEqual(result_text(action), "")

    def test_search_arguments_do_not_count_as_an_observation(self):
        for tool in ("grep", "glob", "text_search"):
            self.assertEqual(
                result_text(Action(tool, {"path": "here"}, 1, 1, {}, False)), ""
            )
        action = Action(
            "grep",
            {},
            1,
            1,
            {"output": "visible", "metadata": {"path": "unseen"}},
            False,
        )
        self.assertEqual(result_text(action), "visible")
