import difflib
import unittest

from a_source_ranges import blob, catalog, footprint, inspect, observed, returned
from action_trace import Action


def patch(old, new):
    header = f"diff --git a/f b/f\nindex {blob(old)[:7]}..{blob(new)[:7]} 100644\n"
    return header + "".join(
        difflib.unified_diff(old.splitlines(True), new.splitlines(True), "a/f", "b/f")
    )


class RangesTest(unittest.TestCase):
    def test_changed_blob_and_separate_hunks(self):
        old = "".join(f"line {i}\n" for i in range(30))
        new = old.replace("line 2\n", "two\n").replace("line 23\n", "insert\nline 23\n")
        delta = patch(old, new)
        self.assertEqual(footprint({"f": old}, delta), {("f", 2), ("f", 23)})
        for wrong in (
            delta.replace("+two", "+change"),
            delta.replace("-line 2\n", "-no\n"),
            delta.replace("100644", "100755"),
        ):
            with self.assertRaises(ValueError):
                footprint({"f": old}, wrong)
        with self.assertRaises(ValueError):
            footprint({"f": old + "extra\n"}, delta)

    def test_unique_whole_lines_without_stitching_calls(self):
        text = "a\nb\nc\nd\ne\n"
        index, _ = catalog({"f": text})
        self.assertFalse(observed(index, text[:-2]))
        self.assertFalse(observed(index, text.replace("b", "b ")))
        self.assertFalse(observed(catalog({"f": text, "other": text})[0], text))
        self.assertEqual(len(observed(index, text + text)), 5)

    def test_only_reading_before_the_edit_batch_counts(self):
        text = "one\ntwo\nthree\nfour\nfive\nsix\n"
        index, tests = catalog({"f": text})

        def turn(*tools):
            return (
                [{"reserved_usd": 1, "calls": [t.tool for t in tools]}],
                list(tools),
            )

        first = Action("exec_command", {}, 1, 2, {"stdout": text[:-4]})
        later = Action("file_read", {}, 3, 4, {"content": text})
        edit = Action("file_edit", {}, 3, 4)
        facts, _ = inspect(
            "orch", [turn(first), turn(later, edit)], index, tests, {("f", 5)}
        )
        self.assertEqual(facts["observed"], 5)
        self.assertEqual(facts["edited_observed"], 0)

    def test_read_envelopes(self):
        self.assertEqual(
            returned(
                Action("read", {}, 1, 2, {"output": "10:   中文\n11: "}), "opencode"
            ),
            "  中文\n",
        )
        self.assertEqual(
            returned(
                Action(
                    "read", {}, 1, 2, {"content": [{"type": "text", "text": "full"}]}
                ),
                "pi",
            ),
            "full",
        )
