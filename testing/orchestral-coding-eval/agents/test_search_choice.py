import json
import shutil
import unittest
from unittest.mock import patch

from search_choice import CASES, classify

RG = shutil.which("rg")


def response(*args):
    return {
        "status": "completed",
        "output": [
            {"type": "function_call", "name": "text_search", "arguments": json.dumps(a)}
            for a in args
        ],
    }


class ChoiceTests(unittest.TestCase):
    @unittest.skipUnless(RG, "requires ripgrep for the offline sample oracle")
    def test_all_question_keys_discriminate_repaired_and_original_queries(self):
        expected = {
            "routes": r"attachments/\{|attachments\?|/attachments",
            "call": r"accept\(|reject",
            "index": r"pool\[|cache",
            "tag": r"type\{code}|prefix",
            "group": r"^queue_(fast|slow)$",
            "class": r"^rev[0-9]$",
        }
        self.assertEqual(expected.keys(), CASES.keys())
        for name, pattern in expected.items():
            self.assertEqual(
                classify(response({"pattern": pattern}), name, RG), "matched"
            )
            self.assertEqual(
                classify(response({"pattern": CASES[name][0]}), name, RG), "invalid"
            )
        for name, pattern in [
            ("class", r"^rev\[0-9$"),
            ("group", r"^queue_\(fast|slow$"),
        ]:
            self.assertEqual(
                classify(response({"pattern": pattern}), name, RG), "wrong_matches"
            )

    @unittest.skipUnless(RG, "requires ripgrep for the offline sample oracle")
    def test_accepts_equivalent_separate_literal_queries_but_rejects_decoys(self):
        self.assertEqual(
            classify(
                response(
                    {"pattern": "accept(", "literal": True},
                    {"pattern": "reject", "literal": True},
                ),
                "call",
                RG,
            ),
            "matched",
        )
        self.assertEqual(
            classify(response({"pattern": "accept|reject"}), "call", RG),
            "wrong_matches",
        )
        self.assertEqual(
            classify(response({"pattern": r"accept\(|reject", "limit": 1}), "call", RG),
            "partial",
        )

    def test_refuses_other_tools_or_scope_changes_before_oracle(self):
        with patch("search_choice.hits", side_effect=AssertionError):
            sample = response({"pattern": "x"})
            sample["output"][0]["name"] = "exec_command"
            self.assertEqual(classify(sample, "tag", None), "other_tool")
            for override in (
                {"path": "src"},
                {"include": "*.rs"},
                {"case_sensitive": False},
                {"workspace": "another"},
            ):
                self.assertEqual(
                    classify(response({"pattern": "x", **override}), "tag", None),
                    "scope_changed",
                )
            for limit in (False, 0, 201):
                self.assertEqual(
                    classify(response({"pattern": "x", "limit": limit}), "tag", None),
                    "invalid",
                )
