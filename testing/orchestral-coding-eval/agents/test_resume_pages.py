import unittest

from action_trace import Action
from resume_pages import count, page


def read(text, first=1):
    return Action(
        "read",
        {"offset": first, "path": "src/a"},
        1,
        1,
        {"content": [{"text": text}]},
        False,
    )


class VisiblePageTest(unittest.TestCase):
    def test_count_excludes_cursors_and_same_response(self):
        first = read("x\ny\n\n[12 more lines in file. Use offset=3 to continue.]")
        second = read(
            "y\nz\n\n[Showing lines 2-3 of 14 (50.0KB limit). Use offset=4 to continue.]",
            2,
        )
        counts = count([(None, None, [first, first]), (None, None, [second])])
        self.assertEqual(counts["inline"], 6)
        self.assertEqual(counts["repeated"], 1)
        self.assertEqual(counts["batches"], 2)
        self.assertEqual(counts["additional_reads_in_batch"], 1)

    def test_invalid_cursor_or_changed_body_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "displayed range"):
            page(read("x\n\n[Showing lines 1-1 of 4. Use offset=4 to continue.]"))
        with self.assertRaisesRegex(ValueError, "source changed"):
            count([(None, None, [read("abc")]), (None, None, [read("def")])])
