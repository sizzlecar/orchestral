import unittest

from action_trace import Action
from resume_panel import compare, resumed_usage


def read(start, first=1, revision="same"):
    return Action(
        "file_read",
        {},
        start,
        start,
        {
            "workspace": "workspace",
            "path": "source",
            "revision": revision,
            "content": "abc\ndef\n",
            "start_line": first,
            "end_line": first + 1,
            "eof": True,
            "truncated_line_numbers": [],
        },
        False,
    )


class ResumePanelTests(unittest.TestCase):
    def test_excludes_intersecting_and_later_edit_batches_and_counts_only_unique_rereads(
        self,
    ):
        before = {"deferred": [2, 3]}
        after = {"deferred": [3, 4]}
        inputs = [read(1), read(2, 6), read(3, 14)]
        next_actions = [
            read(5),
            read(5),
            read(6, 6, "changed"),
            read(7, 6),
            Action("file_edit", {}, 7, 7),
            read(8, 14),
        ]
        result = compare((before, after), inputs, next_actions)
        self.assertEqual(result["restored"], [2])
        self.assertEqual(result["newly_deferred"], [4])
        self.assertEqual(result["dedicated_rereads"], 2)
        self.assertEqual(result["rereads_visible_only_with_change"], 2)

    def test_duplicate_earlier_content_not_counted_as_newly_available(self):
        result = compare(
            ({"deferred": [2]}, {"deferred": []}), [read(1), read(2)], [read(5)]
        )
        self.assertEqual(result["dedicated_rereads"], 2)
        self.assertEqual(result["rereads_visible_only_with_change"], 0)

    def test_first_resumed_usage_does_not_replace_missing_values_with_zero(self):
        row = {
            "reserved_usd": 0.1,
            "usage": {"input_tokens": 7, "input_tokens_details": {"cached_tokens": 5}},
        }
        self.assertEqual(
            resumed_usage([row, row]), {"input": 7, "cached": 5, "uncached": 2}
        )
        for logs in ([], [{}], [{}, row]):
            with self.assertRaises(ValueError):
                resumed_usage(logs)
        for bad in (-1, 8, True, None):
            row["usage"]["input_tokens_details"]["cached_tokens"] = bad
            with self.assertRaises(ValueError):
                resumed_usage([row])
