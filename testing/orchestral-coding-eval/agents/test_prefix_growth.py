import unittest

from action_trace import Action
from prefix_growth import measure, snippets


def batch(phase, tokens, cached, actions):
    return (
        phase,
        {
            "usage": {
                "input_tokens": tokens,
                "input_tokens_details": {"cached_tokens": cached},
                "output_tokens": 40,
                "output_tokens_details": {"reasoning_tokens": 30},
            }
        },
        actions,
    )


def item(tool, result):
    return Action(tool, {}, 1, result=result, error=False)


class GrowthTests(unittest.TestCase):
    def test_cutoff_keeps_input_but_excludes_edit_output_and_later_calls(self):
        read = item("file_read", {"content": "first"})
        c = measure(
            [
                batch("other", 120, 100, [read]),
                batch("with_edit", 190, 110, [item("file_edit", {})]),
                batch("other", 240, 180, [read]),
            ]
        )
        self.assertEqual(
            (c["turns"], c["reached_edit"], c["requests"], c["proposals"]), (1, 1, 1, 1)
        )
        self.assertEqual(
            (
                c["initial_uncached"],
                c["input_growth"],
                c["cache_shortfall"],
                c["uncached"],
            ),
            (20, 70, 10, 100),
        )
        self.assertEqual((c["output"], c["reasoning"]), (40, 30))

    def test_no_edit_cache_surplus_and_inconsistent_usage(self):
        c = measure([batch("other", 90, 80, []), batch("without_tools", 150, 120, [])])
        self.assertEqual(
            (c["uncached"], c["cache_surplus"], c["reached_edit"]), (40, 30, 0)
        )
        for cached in (-1, 101):
            with self.assertRaises(ValueError):
                measure([batch("other", 100, cached, [])])

    def test_cross_tool_lines_are_counted_only_against_first_source(self):
        line = "可见内容" * 9
        actions = [
            item("read", {"content": [{"type": "text", "text": line + "\n" + line}]}),
            item("bash", {"output": "lib.rs:3:" + line}),
            item(
                "text_search",
                {"matches": [{"preview": "near", "context_before": [line]}]},
            ),
        ]
        c = measure([batch("other", 50, 40, actions)])
        self.assertEqual(c["selected_bytes"], 4 * len(line.encode()))
        self.assertEqual(c["cross_tool_bytes"], 2 * len(line.encode()))

    def test_numbered_and_compact_results_retain_context(self):
        search = item(
            "text_search",
            {
                "match_columns": ["line_number", "preview", "context_after"],
                "matches": [
                    {"rows": [[3, "first", ["next"]]]},
                    {"lines": [[8, "line"]]},
                ],
            },
        )
        self.assertEqual(
            list(snippets(search)),
            [("search", "first"), ("search", "next"), ("search", "line")],
        )
        search.result["matches"][0]["rows"][0].pop()
        with self.assertRaises(ValueError):
            list(snippets(search))
