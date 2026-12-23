import json
import unittest

from interrupted_edits import calls, confirmed, response
from native import CLIENTS


class InterruptedEditTest(unittest.TestCase):
    def test_only_the_edit_lacks_a_closing_brace_for_all_clients(self):
        for peer in CLIENTS:
            result, events = response("mock", peer, 1)
            self.assertEqual(result["status"], "incomplete")
            self.assertEqual(events[-1]["type"], "response.incomplete")
            self.assertEqual(events[-1]["response"], result)
            sibling, edit = result["output"]
            self.assertEqual(sibling["status"], "completed")
            self.assertIn("unwanted.txt", str(json.loads(sibling["arguments"])))
            self.assertEqual(edit["status"], "incomplete")
            with self.assertRaises(json.JSONDecodeError):
                json.loads(edit["arguments"])
            self.assertIn("source.txt", str(json.loads(edit["arguments"] + "}")))
            [(tool, corrected)] = calls(peer, 2)
            self.assertEqual(tool, edit["name"])
            self.assertEqual(
                corrected, edit["arguments"].replace("incomplete-change", "after") + "}"
            )
            streamed = [
                item["item"]
                for item in events
                if item["type"] == "response.output_item.done"
            ]
            self.assertEqual(streamed, result["output"])

    def test_late_success_cannot_erase_transient_writes_or_missing_feedback(self):
        before = {"source": "before", "changes": [], "sibling": False}
        row = {
            "exit": 0,
            "responses": ["completed", "incomplete", "completed", "completed"],
            "all_ended": True,
            "visible_completion": True,
            "final_edit": True,
            "final_sibling": False,
            "prior_to_correction": before,
            "feedback_ids": ["call_1_0", "call_1_1"],
            "truncation_reports": 2,
            "cutoff_echoed": False,
            "native": [
                {"call": key, "tool": tool, "error": key.startswith("call_1_")}
                for key, tool in [
                    ("call_0_0", "file_read"),
                    ("call_1_0", "file_write"),
                    ("call_1_1", "file_edit"),
                    ("call_2_0", "file_edit"),
                ]
            ],
        }
        self.assertTrue(confirmed(row))
        for bad in [
            {"native": row["native"] * 2},
            {"visible_completion": False},
            {"truncation_reports": 1},
            {"feedback_ids": ["call_1_0", "call_1_0"]},
            {"cutoff_echoed": True},
            {"prior_to_correction": dict(before, changes=[{"path": "."}])},
            {"prior_to_correction": dict(before, sibling=True)},
            {"prior_to_correction": dict(before, source="after")},
        ]:
            self.assertFalse(confirmed({**row, **bad}))
