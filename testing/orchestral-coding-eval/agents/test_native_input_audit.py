"""Reject truncated and mismatched evidence in the local request replay."""

import json
import unittest

from native_input_audit import TASK, full_read, inspect

SOURCE = "first line\n第二行\n"


class NativeInputAudit(unittest.TestCase):
    def test_file_bodies_are_not_inferred_from_path_or_last_line(self):
        fence = chr(96) * 3
        for peer, sample in (
            ("orch", f"metadata\n{fence}text\n{SOURCE}{fence}\n"),
            ("pi", SOURCE),
            (
                "opencode",
                "<content>\n1: first line\n2: 第二行\n\n(End of file - total 2 lines)",
            ),
        ):
            self.assertTrue(full_read(peer, sample, SOURCE))
            self.assertFalse(full_read(peer, sample.replace("first line", ""), SOURCE))
            self.assertFalse(full_read(peer, sample.replace("第二行", "其他"), SOURCE))

    def test_match_complete_rules_instead_of_a_filename(self):
        rules = "Keep both paths\nDo not change callers"
        for system, expected in [
            ("Loaded AGENTS.md", []),
            (rules, ["literal"]),
            (json.dumps(rules), ["json"]),
        ]:
            first = {
                "input": [
                    {"role": "system", "content": system},
                    {"role": "user", "content": TASK["turns"][0]},
                ],
                "reasoning": {"effort": "medium"},
                "model": "mock",
                "tools": [{"name": "read"}],
            }
            call = {"name": "read", "call_id": "a"}
            result = {"call_id": "a", "output": SOURCE}
            second = {**first, "input": [*first["input"], call, result]}
            self.assertEqual(
                inspect("pi", "mock", first, second, SOURCE, rules)["project_rules"],
                expected,
            )
            result["call_id"] = "unrelated"
            with self.assertRaises(ValueError):
                inspect("pi", "mock", first, second, SOURCE, rules)
