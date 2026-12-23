import json
import unittest

from edit_batch_choice import CASES, grade


class EditChoiceTest(unittest.TestCase):
    def decision(self, case, **args):
        call = {
            "name": "file_edit",
            "type": "function_call",
            "arguments": json.dumps({"path": case[1], **args}),
        }
        return grade({"status": "completed", "output": [call]}, case)[0]

    def test_distinct_original_matches_produce_expected_files(self):
        for case in CASES:
            k, _, _, source, changes = case
            with self.subTest(case=k):
                target = source
                for a, b in changes:
                    self.assertIn(a, target)
                    target = target.replace(a, b, 1)
                before = source.splitlines(True)
                edits = []
                for i, (a, b) in enumerate(
                    zip(before, target.splitlines(True), strict=True)
                ):
                    if a != b:
                        prefix = before[i - 1] if source.count(a) > 1 else ""
                        edits.append({"old_text": prefix + a, "new_text": prefix + b})
                self.assertEqual(
                    self.decision(case, edits=edits),
                    "single" if len(changes) == 1 else "batch",
                )
                self.assertEqual(
                    self.decision(case, old_text=source, new_text=target), "single"
                )

    def test_rejects_partial_or_ambiguous_and_changes_before_confirmation(self):
        ports = CASES[0]
        self.assertEqual(
            self.decision(ports, old_text="3000", new_text="4080"), "ambiguous"
        )
        self.assertEqual(
            self.decision(
                ports,
                old_text="[client]\nport = 3000",
                new_text="[client]\nport = 4080",
            ),
            "wrong",
        )
        ordered = CASES[-1]
        self.assertEqual(
            self.decision(
                ordered,
                old_text=ordered[3],
                new_text=ordered[3]
                .replace("manager", "editor")
                .replace("analyst", "editor"),
            ),
            "wrong",
        )
        self.assertEqual(
            self.decision(ordered, edits=[], old_text="manager", new_text="editor"),
            "invalid",
        )
