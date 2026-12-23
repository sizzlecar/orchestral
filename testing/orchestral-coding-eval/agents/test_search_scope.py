import unittest

from action_trace import Action
from search_scope import before_edit, inspect, verify_preview


class SearchScopeTests(unittest.TestCase):
    def test_edit_batch_never_counts_as_prior_search(self):
        lookup = Action("text_search", {}, 4)
        peer = Action("file_edit", {}, 4)
        self.assertEqual(before_edit([lookup, peer]), 0)
        self.assertEqual(before_edit([Action("file_read", {}, 3), lookup, peer]), 1)
        with self.assertRaises(ValueError):
            before_edit([lookup, Action("file_read", {}, 1)])

    def test_overlapping_search_context_uses_source_indices_and_utf8(self):
        page = {
            "matches": [
                {
                    "path": "code.rs",
                    "line_number": 2,
                    "preview": "文",
                    "context_before": ["a"],
                    "context_after": ["b"],
                },
                {
                    "path": "code.rs",
                    "line_number": 3,
                    "preview": "b",
                    "context_before": ["文"],
                },
                {"path": "test.rs", "line_number": 3, "preview": "b"},
            ]
        }
        counts, direct, context = inspect(page, {"code.rs"})
        self.assertEqual(direct, {("code.rs", 1), ("code.rs", 2), ("test.rs", 2)})
        self.assertEqual(context - direct, {("code.rs", 0)})
        self.assertEqual(counts["duplicate_bytes"], 4)
        self.assertEqual(counts["changed_paths"], 1)
        self.assertEqual(counts["paths"], 2)
        page["matches"][0]["preview_truncated"] = True
        with self.assertRaises(ValueError):
            inspect(page, set())

    def test_archive_rows_require_real_first_line_and_count(self):
        page = {
            "count": 2,
            "completeness": "partial",
            "matches": [{"path": "src", "line_number": n} for n in (9, 3)],
        }
        header = "Stored partial search page. 2 hits in 1 files."
        row = '\n["src",3,2]'
        self.assertEqual(
            verify_preview(page, '{"path":"sr', header + row)["old_paths"], 0
        )
        for bad in [
            header,
            header + row + row,
            header + '\n["src",9,2]',
            header + '\n["src",3,1]',
            header + '\n["other",3,2]',
            header.replace("partial", "complete") + row,
        ]:
            with self.assertRaises(ValueError):
                verify_preview(page, "", bad)
