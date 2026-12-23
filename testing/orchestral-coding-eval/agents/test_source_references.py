import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

from source_references import check


class SourceReferenceTests(unittest.TestCase):
    def scan(self, text):
        return check(text, {"a/file.rs", "b/file.rs", "a/main.rs"}, lambda _: 100)

    def test_multi_span_label_may_link_to_its_first_line_or_its_full_extent(self):
        for anchor in ("", "#L2", "#L2-L19"):
            result = self.scan(f"[`main.rs:2–6, 15-19`](a/main.rs{anchor})")
            self.assertEqual(result["observed"]["in_bounds"], 1)
            self.assertEqual(result["observed"]["ranges"], 2)
            self.assertFalse(result["inspect"])

    def test_wrong_target_and_invalid_ranges_are_not_credited(self):
        result = self.scan(
            "[file.rs:2](a/main.rs#L2) [main.rs:2-10, 16-22](a/main.rs#L2-L11)\na/main.rs:0 a/main.rs:4-2 a/main.rs:101"
        )
        self.assertEqual(result["observed"]["in_bounds"], 0)
        self.assertEqual(
            [r["reason"] for r in result["inspect"]],
            ["different_link_path", "different_link_range"] + ["out_of_bounds"] * 3,
        )

    def test_link_only_selecting_first_range_still_requires_review(self):
        result = self.scan("[main.rs:2-10, 16-22](a/main.rs#L2-L10)")
        self.assertEqual(result["observed"]["ranges"], 2)
        self.assertEqual(result["inspect"][0]["reason"], "first_span_only")
        result = self.scan("[main.rs:2-10, 16-122](a/main.rs#L2-L10)")
        self.assertEqual(result["inspect"][0]["reason"], "out_of_bounds")

    def test_suffix_requires_unambiguous_earlier_evidence_in_reading_order(self):
        result = self.scan(
            "file.rs:2 [file.rs:3](a/file.rs) file.rs:5 b/file.rs:8 file.rs:9"
        )
        self.assertEqual(result["observed"]["earlier_path"], 1)
        self.assertEqual(
            [r["reason"] for r in result["inspect"]], ["ambiguous", "ambiguous"]
        )
