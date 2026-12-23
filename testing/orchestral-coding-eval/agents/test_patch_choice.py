import json
import unittest

from patch_choice import CASES, classify, proposal, source
from patch_conflicts import first_mismatch


def call(name, **fields):
    return {"type": "function_call", "name": name, "arguments": json.dumps(fields)}


def score(case, *calls, ok=False):
    return classify({"status": "completed", "output": list(calls)}, case, lambda _: ok)[
        0
    ]


class PatchChoice(unittest.TestCase):
    def test_originals_rejected_and_corrected_updates_require_confirmation(self):
        for case in CASES:
            path, index, _, _ = first_mismatch(
                {"input": {case[1]: source(case)}, "patch": proposal(case)}
            )
            self.assertEqual((path, index), (case[1], 1))
            if case[5] is not None:
                fixed = (*case[:3], case[2], case[5], *case[5:])
                update = call("apply_patch", patch=proposal(fixed))
                self.assertEqual(score(case, update), "unverified")
                self.assertEqual(score(case, update, ok=True), "exact")
                self.assertEqual(
                    score(case, call("apply_patch", patch=proposal(case)), ok=True),
                    "unverified",
                )

    def test_wrong_content_paths_or_sibling_actions_never_count(self):
        case = CASES[1]
        args = {"path": case[1], "old_text": case[2], "new_text": case[5]}
        edit = call("file_edit", **args)
        self.assertEqual(score(case, edit, ok=True), "exact")
        self.assertEqual(
            score(case, edit, call("file_read", path=case[1]), ok=True), "other"
        )
        for k, v in [
            ("path", "elsewhere"),
            ("new_text", "unexpected"),
            ("old_text", "missing"),
            ("workspace", "/other"),
        ]:
            self.assertNotEqual(
                score(case, call("file_edit", **{**args, k: v}), ok=True), "exact"
            )

    def test_controls_require_exclusive_inspection(self):
        for case in CASES[-2:]:
            read = call("file_read", path=case[1])
            edit = call("apply_patch", patch=proposal(case))
            self.assertEqual(score(case, read), "inspect")
            self.assertEqual(score(case, edit), "control_edit")
            self.assertNotEqual(score(case, read, edit), "inspect")
            self.assertNotEqual(score(case), "inspect")
