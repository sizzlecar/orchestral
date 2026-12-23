import json
import unittest

from search_replay import suggestion


class SearchReplay(unittest.TestCase):
    def test_requires_matching_native_and_model_error_forms(self):
        metadata = {"code": "text_search_pattern_invalid", "status": "rejected"}
        message = "invalid syntax\n" + json.dumps({"pattern": r"x\("})
        native = json.dumps({**metadata, "message": message})
        head = json.dumps({"is_error": True, "result": metadata})
        wire = head + '\n"message" (final newline: no)\n```text\n' + message + "\n```\n"
        self.assertEqual(suggestion(wire), r"x\(")
        self.assertEqual(suggestion(native), suggestion(wire))
        self.assertIsNone(
            suggestion(json.dumps({**metadata, "message": "invalid syntax"}))
        )
        with self.assertRaises(ValueError):
            suggestion(wire.rstrip())
        with self.assertRaises(ValueError):
            suggestion(wire.replace("message", "unrecognized"))

    def test_cannot_inject_another_workspace_or_tool_through_suggestion(self):
        for payload in [
            {"pattern": "x", "path": "/"},
            {"tool": "read"},
            {"pattern": False},
        ]:
            message = "failure\n" + json.dumps(payload)
            with self.assertRaises(ValueError):
                suggestion(
                    json.dumps(
                        {"code": "text_search_pattern_invalid", "message": message}
                    )
                )
