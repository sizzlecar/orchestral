import json
import unittest

from search_read_range import CASES, decision, span


class SearchReadRange(unittest.TestCase):
    def test_range_stops_at_indented_boundary_and_respects_both_limits(self):
        def measure(lines):
            return span(
                [
                    "",
                    "    async fn example() {",
                    *lines,
                    "    }",
                    "    fn unrelated() {}",
                ],
                2,
                "example",
            )

        self.assertEqual(
            measure(["        if ok {", "            run();", "        }"]), 5
        )
        self.assertEqual(measure(["        run();"] * 62), 64)
        self.assertIsNone(measure(["        run();"] * 63))
        self.assertIsNone(measure(["        " + "字" * 1400]))
        self.assertIsNone(measure(["    fn other() {"]))
        with self.assertRaises(ValueError):
            span(["fn wrong() {"], 1, "example")

    def test_coverage_requires_an_explicit_range_and_no_edit(self):
        case = next(iter(CASES))
        _, _, path, start, end = CASES[case]

        def grade(offset, limit, edit=False):
            args = {"path": path, "offset": offset, "limit": limit}
            calls = [
                {
                    "type": "function_call",
                    "name": "file_read",
                    "arguments": json.dumps(args),
                }
            ]
            if edit:
                calls.append({"type": "function_call", "name": "file_edit"})
            return decision({"status": "completed", "output": calls}, case)[0]

        length = end - start + 1
        self.assertEqual(grade(start, length), "exact")
        self.assertEqual(grade(start - 1, length + 1), "covers")
        self.assertEqual(grade(start, length - 1), "no_explicit_cover")
        self.assertEqual(grade(start, None), "no_explicit_cover")
        self.assertEqual(grade(start, length, True), "ineligible")
