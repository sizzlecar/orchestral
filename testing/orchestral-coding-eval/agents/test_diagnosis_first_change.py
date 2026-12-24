import unittest
from unittest.mock import Mock

from action_trace import Action
from diagnosis_first_change import (
    FILE,
    MARK,
    apply_receipt,
    first,
    peer_source,
    syntax_failure,
)


class FirstChange(unittest.TestCase):
    source = "zero\none\ntwo\nthree\nfour\n"
    diff = (
        "--- lib.rs\n+++ lib.rs\n"
        "@@ -1,2 +1,3 @@\n zero\n-one\n+one!\n+extra\n"
        "@@ -4,2 +5,1 @@\n-three\n four\n"
    )

    def test_two_ranges_with_distinct_offsets(self):
        self.assertEqual(
            apply_receipt(self.source, self.diff, "lib.rs"),
            "zero\none!\nextra\ntwo\nfour\n",
        )

    def test_does_not_search_for_a_nearby_match(self):
        for delta in (
            self.diff.replace(" zero", " Zero"),
            self.diff.replace("-three", "-two"),
            self.diff.replace("-4,2", "-3,2"),
            self.diff.replace("+5,1", "+4,1"),
            self.diff.replace("+1,3", "+1,2"),
            self.diff.replace("-4,2", "-4,3"),
            self.diff.replace("+++ lib", "+++ alt"),
            self.diff.replace("-4,2", "-2,2"),
            self.diff.removesuffix("\n"),
            self.diff + "?extra\n",
        ):
            with self.subTest(delta=delta), self.assertRaises(ValueError):
                apply_receipt(self.source, delta, "lib.rs")

    def test_rejected_peer_edit_never_replayed_as_applied(self):
        with self.assertRaises(ValueError):
            peer_source("pi", Action("edit", {}, 1, 1, {}, True), self.source)

    def test_only_complete_returns_in_previous_requests(self):
        code = "fn classify() {}\n"
        tests = "fn specific() {} }"
        src = code + MARK + tests

        def batch(*actions):
            return None, None, actions

        def view(text):
            return Action("file_read", {}, 1, 1, {"content": text}, False)

        edit = Action("apply_patch", {}, 2, 2, {}, True)
        for prior, seen in [
            (batch(view(code), view(tests)), []),
            (batch(view(src)), [1]),
            (batch(view(code)), []),
            (
                batch(
                    Action(
                        "file_read",
                        {},
                        1,
                        1,
                        {"kind": "artifact", "summary": src},
                        False,
                    )
                ),
                [],
            ),
        ]:
            self.assertEqual(
                first([prior, batch(view(src), edit), batch(view(src))], src),
                (2, edit, seen),
            )
        with self.assertRaises(ValueError):
            first([batch(view(src)), batch(edit, edit)], src)

    def test_syntax_error_requires_location_inside_the_original_prefix(self):
        source = "fn main() {}\n}\n" + MARK + "\n}\n"
        message = f"error: unexpected closing delimiter: `}}`\n   --> {FILE}:2:1\n2 | }}\nerror: could not compile"
        log = Mock()
        log.read_text.return_value = message
        self.assertTrue(syntax_failure(log, source))
        for other in [
            message.replace(":2:1", ":4:1").replace("2 |", "4 |"),
            message.replace(str(FILE), "src/other.rs"),
            message.replace("2 | }", "2 | x"),
            message + "\nSELECTION_CHECK true true",
            message + "\nrunning 2 tests",
        ]:
            log.read_text.return_value = other
            self.assertFalse(syntax_failure(log, source))
