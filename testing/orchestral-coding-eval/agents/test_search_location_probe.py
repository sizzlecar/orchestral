import copy
import unittest

import search_lines as verify
from search_location_probe import CASES, classify, sample


class LocationTests(unittest.TestCase):
    def test_positions_bound_to_input_and_context(self):
        hits = verify.fixture(sample())["hits"]
        limits = [
            h
            for h in hits
            if h["path"] == "west.py"
            and any(f"limit={i}," in h["preview"] for i in range(8))
        ]
        tests = {
            "adjacent": [
                h for h in hits if h["context_before"][-1].strip() == "# drain barrier"
            ],
            "unicode": [
                h for h in hits if h["context_before"][-1].strip() == "# 西区只读入口"
            ],
            "edge": limits[-1:],
            "filter": [
                h
                for h in hits
                if h["path"] == "east.py" and "limit=11, audit=True" in h["preview"]
            ],
        }
        for case, _, expected in CASES:
            (hit,) = tests[case]
            self.assertEqual(expected, f"{hit['path']}:{hit['line_number']}")
        for hit in hits:
            start = hit["match_start_byte"]
            self.assertEqual(
                hit["preview"].encode()[start : hit["match_end_byte"]],
                b"register_handler(",
            )
            self.assertEqual(start + 1, hit["column"])

    def test_no_partial_answers_or_tool_actions(self):
        answer = "src.py:31"
        message = {
            "type": "message",
            "content": [{"type": "output_text", "text": answer}],
        }

        def score(*outputs, status="completed"):
            return classify({"status": status, "output": list(outputs)}, answer)[0]

        self.assertEqual(score({"type": "reasoning"}, message), "correct")
        self.assertEqual(score(message, status="incomplete"), "other")
        self.assertEqual(score(message, {"type": "function_call"}), "other")
        for text in ["src.py:32", "other.py:31", "See src.py:31", " `src.py:31` "]:
            message["content"][0]["text"] = text
            self.assertEqual(score(message), "other")

    def test_rebuild_shared_edges_and_reject_unaccounted_lines(self):
        view = {
            "match_columns": [
                "column",
                "match_start_byte",
                "match_end_byte",
                "lines_before",
                "lines_after",
            ],
            "line_columns": ["line_number", "text", "match_if_present"],
            "matches": [
                {
                    "path": "a",
                    "lines": [
                        [1, "x", [1, 0, 1, 0, 2]],
                        [2, " "],
                        [3, "x", [1, 0, 1, 2, 0]],
                    ],
                }
            ],
        }
        restored = verify.restore(view)
        self.assertEqual(restored["hits"][0]["context_after"], [" ", "x"])
        self.assertEqual(restored["hits"][1]["context_before"], ["x", " "])
        for bad in [[1, "x"], [4, "extra"]]:
            changed = copy.deepcopy(view)
            changed["matches"][0]["lines"].append(bad)
            with self.assertRaises(ValueError):
                verify.restore(changed)

    def test_wide_format_is_a_separate_prior_change(self):
        page = sample()
        page["matches"] *= 4
        self.assertIs(verify.previous_format(page), page)
        page["completeness"] = "partial"
        wide = verify.previous_format(page)
        self.assertEqual(wide["file_columns"], ["path", "rows"])
        self.assertEqual(
            [dict(zip(wide["file_columns"], r, strict=True)) for r in wide["matches"]],
            page["matches"],
        )
