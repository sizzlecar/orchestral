import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from selection_meter_replay import compare


class ReplayTests(unittest.TestCase):
    def compare_pairs(self, responses):
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("selection_meter_replay.load", return_value=[]),
            patch("selection_meter_replay.observed_workspace", return_value="/work"),
            patch("resume_history.capture", side_effect=responses) as capture,
        ):
            task = Path(tmp) / "task"
            records = task / "attempt-1/session-journals"
            records.mkdir(parents=True)
            (records / "session-1.json").write_text("[]")
            compare(task, 1, ["a", "b"], "config", b"rules")
            return capture.call_args_list

    def test_reverse_order_for_expanded_and_compare_narrow_deferrals(self):
        wide = {"deferred": [], "request_sha256": "x"}
        narrow = {"deferred": [2], "request_sha256": "y"}
        calls = self.compare_pairs([wide] * 4 + [narrow] * 2)
        self.assertEqual([c.args[1] for c in calls], list("baabba"))
        self.assertTrue(all(c.kwargs["fingerprint"] for c in calls))
        self.assertTrue(all(c.kwargs["narrow"] for c in calls[-2:]))

    def test_equal_length_is_insufficient_and_wide_control_must_be_complete(self):
        first = {"deferred": [], "bytes": 100, "request_sha256": "x"}
        with self.assertRaisesRegex(ValueError, "request mismatch"):
            self.compare_pairs([first, dict(first, request_sha256="y")])
        with self.assertRaisesRegex(ValueError, "incomplete"):
            self.compare_pairs([first] * 2 + [dict(first, deferred=[3])] * 2)
