import unittest
from dataclasses import replace

from action_trace import Action
from instruction_coverage import declarations
from search_lines import FIELDS, fixture


class Locations(unittest.TestCase):
    def setUp(self):
        self.hint = {"name": "handles_repeated_input", "line_number": 11}
        self.hit = Action(
            "text_search",
            {},
            1,
            1,
            {
                "match_columns": FIELDS,
                "matches": [
                    {
                        "path": "unit.rs",
                        "rows": [[12, 5, 4, 11, "    check();"]],
                        "nearby_tests": [self.hint],
                    }
                ],
            },
            False,
        )

    def test_hints_are_separate_from_declarations_and_not_counted_on_failure(self):
        self.assertEqual(declarations(self.hit, "orch"), (set(), {self.hint["name"]}))
        self.assertIn("nearby_tests", self.hit.result["matches"][0])
        self.assertEqual(
            declarations(replace(self.hit, error=True), "orch"), (set(), set())
        )
        single = replace(
            self.hit,
            result={
                "matches": [{"preview": "fn test_it() {", "nearby_test": self.hint}]
            },
        )
        self.assertEqual(
            declarations(single, "orch"), ({"test_it"}, {self.hint["name"]})
        )

    def test_shared_start_is_reversible_and_does_not_shift_preview_or_context(self):
        page = {
            "match_columns": [
                "line_number",
                "column",
                "match_end_byte",
                "preview",
                "context_before",
            ],
            "match_start_byte": "column - 1",
            "matches": [
                {"path": "unit.rs", "rows": [[12, 5, 7, "    读", ["fn near() {"]]]}
            ],
        }
        data = fixture(page)
        self.assertEqual(data["metadata"], {})
        self.assertEqual(data["hits"][0]["match_start_byte"], 4)
        self.assertEqual(data["hits"][0]["match_end_byte"], 7)
        self.assertEqual(data["hits"][0]["preview"], "    读")
        self.assertEqual(
            declarations(replace(self.hit, result=page), "orch"), ({"near"}, set())
        )
        for invalid in ("column", None):
            with self.assertRaises(ValueError):
                fixture({**page, "match_start_byte": invalid})
        page["matches"][0]["rows"][0][1] = 0
        with self.assertRaises(ValueError):
            fixture(page)

    def test_wide_file_rows_and_numbered_contexts_retain_their_locations(self):
        fields = ["path", "rows", "nearby_tests"]
        group = self.hit.result["matches"][0]
        wide = {
            **self.hit.result,
            "file_columns": fields,
            "matches": [[group[f] for f in fields]],
        }
        numbered = {
            "line_columns": ["line_number", "text", "match_if_present"],
            "match_columns": FIELDS[1:4] + ["lines_before", "lines_after"],
            "matches": [
                {
                    "path": "unit.rs",
                    "lines": [[12, "    check();", [5, 4, 11, 0, 0]]],
                    "nearby_tests": [self.hint],
                }
            ],
        }
        for value in (wide, numbered):
            self.assertEqual(
                declarations(replace(self.hit, result=value), "orch"),
                (set(), {self.hint["name"]}),
            )
        wide["matches"][0].pop()
        with self.assertRaises(ValueError):
            declarations(replace(self.hit, result=wide), "orch")

    def test_rejects_invalid_source_location(self):
        self.hint["line_number"] = 0
        with self.assertRaises(ValueError):
            declarations(self.hit, "orch")
