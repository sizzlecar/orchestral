import unittest

from d_review_findings import check, span, summarize


class ReviewFindingTests(unittest.TestCase):
    def setUp(self):
        self.turn = {
            "answer": "first\n\nsecond\ngit diff --check",
            "exit": 0,
            "commands": [
                {
                    "command": "git diff --check && git diff --stat",
                    "exit": 0,
                    "complete_output": True,
                    "tool_error": False,
                }
            ],
            **dict.fromkeys(
                (
                    "timeout",
                    "output_limit",
                    "violations",
                    "review",
                    "edit_observations",
                    "workspace_events",
                    "changed_paths",
                    "cumulative_delta",
                ),
                False,
            ),
        }
        self.packet = {"task": "D14", "turns": [self.turn]}
        self.note = {
            "task": "D14",
            "criteria": ["yes"] * 4,
            "evidence": ["1", "3"],
            "claimed_diff_check": 4,
            "other_defects": 0,
        }

    def test_line_citations_use_visible_lines_including_blanks(self):
        lines = self.turn["answer"].splitlines()
        self.assertEqual(span(lines, "1-3"), ["first", "", "second"])
        for loc in ("0", "2", "3-2", "3-5", "-1", "1-"):
            with self.assertRaises(ValueError):
                span(lines, loc)

    def test_rejects_edits_or_unwitnessed_verification(self):
        check(self.packet, self.note)
        self.turn["workspace_events"] = ["write"]
        with self.assertRaises(ValueError):
            check(self.packet, self.note)
        self.turn["workspace_events"] = []
        self.turn["commands"][0]["exit"] = 1
        with self.assertRaises(ValueError):
            check(self.packet, self.note)

    def test_missing_or_reused_evidence_is_not_a_finding(self):
        item = (
            "anonymous",
            "hash",
            self.packet,
            {"key": "D14-1-orch", "delivered": True},
        )
        for entries in ([], [item], [item, item]):
            with self.assertRaises(ValueError):
                summarize(entries, {"hash": self.note})
        self.note["evidence"][1] = "-"
        with self.assertRaises(ValueError):
            check(self.packet, self.note)
