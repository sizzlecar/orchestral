import unittest
from types import SimpleNamespace

from search_line_coverage import without_coverage
from search_read_overlap import lines, measure


def action(tool, **result):
    return SimpleNamespace(tool=tool, result=result, error=False)


class SearchReadOverlap(unittest.TestCase):
    def test_line_numbers_across_grouped_and_dense_rows(self):
        p = {
            "match_columns": [
                "line_number",
                "preview",
                "context_before",
                "context_after",
            ],
            "file_columns": ["path", "rows"],
            "matches": [["a", [[3, "hit", ["before"], ["after"]]]]],
        }
        expected = {("a", 2, "before"), ("a", 3, "hit"), ("a", 4, "after")}
        self.assertEqual(set(lines(p)), expected)
        dense = {
            "matches": [
                {
                    "path": "a",
                    "lines": [[2, "before"], [3, "hit", [1, 2]], [4, "after"]],
                }
            ]
        }
        self.assertEqual(set(lines(dense)), expected)
        self.assertEqual(
            without_coverage(
                {"matches": [{"all_file_lines": True, **dense["matches"][0]}]}
            ),
            dense,
        )

    def test_mixed_batches_scope_and_incomplete_lines(self):
        q = action(
            "text_search",
            matches=[
                {
                    "path": "f",
                    "line_number": 2,
                    "preview": "行",
                    "context_after": ["tail"],
                }
            ],
        )
        read = action(
            "file_read",
            path="f",
            start_line=2,
            end_line=3,
            content="行\r\ntail\n",
            truncated=True,
            truncation_reasons=["line_limit"],
            truncated_line_numbers=[],
        )
        cmd = action("exec_command")
        self.assertEqual(measure([(1, [q, read])])[0]["same_path"], 0)
        batches = [(1, [q, cmd]), (2, [read])]
        self.assertEqual(measure(batches)[0]["same_path"], 0)
        self.assertEqual(measure(batches, allow_mixed=True)[0]["identical"], 1)
        self.assertEqual(
            measure([(1, [q]), (2, [cmd]), (3, [read])], allow_mixed=True)[0][
                "same_path"
            ],
            0,
        )
        read.result["content"] = "行\nupdated"
        self.assertEqual(measure([(1, [q]), (2, [read])])[0]["known"], 1)
        read.result["truncated_line_numbers"] = [3]
        self.assertEqual(measure([(1, [q]), (2, [read])])[0]["excluded_clipped"], 1)
