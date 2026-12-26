import json
import unittest
from dataclasses import replace

from action_trace import Action
from known_file_choice import classify
from known_file_trace import inspect_turn


def response(name, args):
    return {
        "status": "completed",
        "output": [
            {"type": "function_call", "name": name, "arguments": json.dumps(args)}
        ],
    }


class ChoiceTests(unittest.TestCase):
    def test_search_needs_both_the_target_and_the_correct_scope(self):
        q = {"pattern": "bx42", "path": "logs/build.txt"}
        self.assertEqual(
            classify(response("text_search", q), "event")[0], "scoped_search"
        )
        for query in [
            {"pattern": "bx42"},
            dict(q, path="logs"),
            dict(q, pattern="worker"),
        ]:
            self.assertEqual(
                classify(response("text_search", query), "event")[0], "other"
            )
        two = response("text_search", q)
        two["output"] *= 2
        self.assertEqual(classify(two, "event")[0], "other")

    def test_explicit_range_cannot_count_a_broad_read(self):
        q = {"path": "src/router.rs", "offset": 120, "limit": 8}
        self.assertEqual(classify(response("file_read", q), "range")[0], "direct_read")
        self.assertEqual(
            classify(response("file_read", dict(q, limit=400)), "range")[0], "other"
        )

    def test_only_distinct_ordered_batches_with_exact_path_match(self):
        q = "files.csv"
        find = Action(
            "file_search",
            {"pattern": q},
            1,
            1,
            {"matches": [q], "root": ".", "completeness": "complete"},
        )
        read = Action("file_read", {"path": q}, 2, 2)
        search = Action("text_search", {"path": q}, 3, 3)
        name = "lookup_read_search"
        self.assertEqual(inspect_turn([[find], [read], [search]], q)[name], 1)
        for batches in [
            [[find, read], [search]],
            [[find], [read, search]],
            [[find], [read], [replace(search, args={"path": "unrelated"})]],
            [[replace(find, error=True)], [read], [search]],
        ]:
            self.assertEqual(inspect_turn(batches, q)[name], 0)
        self.assertEqual(
            inspect_turn([[find], [read], [search]], "find a file")[name], 0
        )
