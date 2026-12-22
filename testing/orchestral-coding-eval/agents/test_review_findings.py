import copy
import unittest

from review_findings import summarize, verify


class ReviewFindingsTests(unittest.TestCase):
    def setUp(self):
        self.packet = {
            "turns": [{"answer": "evidence\n\n"}, {"answer": "first\nsecond"}],
            "criteria": ["investigation", "boundary", "effects", "tests"],
        }
        self.note = {
            "rationale": "Reviewed against source.",
            "packet_sha256": "hash",
            "criteria": [
                {"turn": turn, "finding": "supported", "lines": [1]}
                for turn in (1, 2, 2, 2)
            ],
        }

    def test_evidence_must_point_to_nonempty_lines_in_the_right_turn(self):
        for field, bad in (
            ("turn", 2),
            ("lines", []),
            ("lines", [0]),
            ("lines", [2]),
            ("lines", [3]),
            ("lines", [True]),
            ("finding", "pass"),
        ):
            with self.subTest(field=field, bad=bad), self.assertRaises(ValueError):
                note = copy.deepcopy(self.note)
                note["criteria"][0][field] = bad
                verify(note, self.packet, "hash")

    def test_no_reuse_after_edit_or_omission(self):
        with self.assertRaises(ValueError):
            verify(self.note, self.packet, "another")
        self.note["criteria"].pop()
        with self.assertRaises(ValueError):
            verify(self.note, self.packet, "hash")

    def test_disputed_items_never_count_as_supported(self):
        rows = [verify(self.note, self.packet, "hash")]
        self.note["criteria"][1]["finding"] = "pending"
        rows.append(verify(self.note, self.packet, "hash"))
        self.note["criteria"][2]["finding"] = "missing"
        rows.append(verify(self.note, self.packet, "hash"))
        result = summarize(rows)
        self.assertEqual(result["reviewed"], 3)
        for group in ("evidence_for_all", "unresolved", "gap"):
            self.assertEqual(result[group], 1)
        self.assertEqual(result["criteria"][1]["pending"], 2)
