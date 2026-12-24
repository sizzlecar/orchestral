import json
import unittest

from array_audit import exact_result
from array_schema import BY_NAME


class AuditTests(unittest.TestCase):
    def propose(self, case, args, arm="array"):
        fixture = BY_NAME[case]
        return exact_result(
            {
                "status": "completed",
                "output": [
                    {
                        "name": "file_edit",
                        "arguments": json.dumps({"path": fixture[1], **args}),
                    }
                ],
            },
            fixture,
            arm,
        )

    def test_disjoint_different_length_edits_use_original_positions(self):
        edits = [
            {"old_text": old, "new_text": new}
            for old, new in reversed(BY_NAME["settings"][4])
        ]
        self.assertEqual(self.propose("settings", {"edits": edits}), "batch")
        self.assertIsNone(self.propose("settings", {"edits": edits + [edits[0]]}))
        self.assertIsNone(self.propose("settings", {"edits": edits[1:]}))

    def test_case_sensitive_deletion_and_exact_schema(self):
        change = {"old_text": "legacy.internal\n", "new_text": ""}
        self.assertEqual(self.propose("remove", change, "current"), "single")
        self.assertIsNone(self.propose("remove", change))
        self.assertEqual(self.propose("remove", {"edits": [change]}), "single")
        self.assertIsNone(
            self.propose("remove", {"edits": [change], "workspace": "/workspace"})
        )
        self.assertIsNone(
            self.propose(
                "remove", {"edits": [{**change, "old_text": "legacy.internal"}]}
            )
        )
