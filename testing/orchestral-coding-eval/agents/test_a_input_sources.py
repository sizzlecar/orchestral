import unittest

from a_input_sources import family, prefix, repeated_bytes, shell_overlap
from action_trace import Action


def row(*calls, cached=2):
    return {
        "reserved_usd": 1,
        "calls": list(calls),
        "usage": {
            "input_tokens": 10,
            "input_tokens_details": {"cached_tokens": cached},
        },
    }


class PrefixTests(unittest.TestCase):
    def test_overlapping_and_disjoint_windows(self):
        self.assertEqual(repeated_bytes(b"abcd-abc", {b"abc", b"bcd"}, 3), 7)
        self.assertEqual(repeated_bytes(b"x" * 255, {b"x" * 256}), 0)

    def test_only_prior_batches_contribute_to_shell_overlap(self):
        data = "甲" * 100
        read = Action("file_read", {}, 1, 2, {"content": data})
        shell = Action(
            "exec_command", {"cmd": "sed -n 1p file"}, 1, 2, {"stdout": data}
        )
        batches = [row("file_read", "exec_command"), row("exec_command")]
        result = shell_overlap(batches, [read, shell, shell])
        self.assertEqual(result["stdout_bytes"], 600)
        self.assertEqual(result["repeated_bytes"], 300)
        self.assertEqual(result["with_repeats"], 1)

    def test_mixed_batch_has_one_successor_and_first_edit_counts(self):
        actions = [
            Action("exec_command", {"cmd": "sed -n 1p input"}, 1, 4),
            Action("file_read", {}, 2, 3),
            Action("file_read", {}, 3, 4),
            Action("apply_patch", {}, 5, 6),
            Action("file_read", {}, 7, 8),
        ]
        rows = [
            row("exec_command", "file_read", "file_read"),
            row("apply_patch"),
            row("file_read"),
        ]
        self.assertEqual(
            list(prefix(rows, actions)),
            [
                ("first", "other", 8),
                ("read+shell_sed", "with_edit", 8),
            ],
        )
        with self.assertRaises(ValueError):
            list(prefix(rows, actions[:-1]))

    def test_non_edit_turn_and_cache_accounting(self):
        poll = Action("write_stdin", {"chars": ""}, 1, 2)
        self.assertEqual(
            list(prefix([row("write_stdin"), row(cached=10)], [poll])),
            [
                ("first", "poll_only", 8),
                ("stdin", "without_tools", 0),
            ],
        )
        with self.assertRaises(ValueError):
            list(prefix([row(cached=11)], []))

    def test_shell_labels_are_limited_to_the_leading_word(self):
        self.assertEqual(
            family(Action("bash", {"command": " sed -n 1p file"}, 1)), "shell_sed"
        )
        self.assertEqual(
            family(Action("bash", {"command": "echo ok && sed -n 1p file"}, 1)),
            "shell_other",
        )
        self.assertEqual(family(Action("unexpected", {}, 1)), "other")
