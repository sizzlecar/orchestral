import unittest
from dataclasses import replace

from action_trace import Action
from resume_history import lines


def read(start, **fields):
    return Action(
        "file_read",
        {},
        start,
        start,
        {
            "workspace": "w",
            "revision": "a",
            "path": "p",
            "content": "one\ntwo",
            "start_line": 1,
            "end_line": 2,
            "eof": True,
            "truncated_line_numbers": [],
            **fields,
        },
        False,
    )


class ResumeTests(unittest.TestCase):
    def test_repeated_lines_respect_identity_and_visible_overlap(self):
        a = read(1)
        b = read(2, content="two", start_line=2)
        self.assertEqual(len(lines([a, b])), 2)
        self.assertEqual(lines([a, b], skip=[2]), lines([b]))
        for key in ("path", "workspace", "revision"):
            self.assertFalse(lines([a]) & lines([read(3, **{key: "changed"})]))
        other = read(4, content="one\ntwo", start_line=3, end_line=4)
        self.assertFalse(lines([a]) & lines([other]))
        self.assertEqual(len(lines([a]) & lines([read(4, content="one\nnew")])), 1)

    def test_malformed_failed_and_partial_reads(self):
        self.assertFalse(
            lines([replace(read(1), error=True), read(2, truncated_line_numbers=[1])])
        )
        self.assertEqual(len(lines([read(2, eof=False)])), 1)
        with self.assertRaises(ValueError):
            lines([read(1, start_line=2)])
