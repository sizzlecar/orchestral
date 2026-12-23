import unittest

from action_trace import Action
from writing_evidence import observed


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.edit = Action("write", {}, 1, 2, error=False)
        self.check = Action(
            "exec_command",
            {"cmd": "python3 -m unittest -v test_workload"},
            3,
            4,
            {
                "exit_code": 0,
                "stdout": "",
                "stderr": "test_ok (test_workload.Case.test_ok) ... ok\nRan 1 test in 0.001s\nOK\n",
            },
            False,
        )

    def test_only_cache_deletion_patch_can_follow_success(self):
        patch = Action(
            "apply_patch",
            {
                "patchText": "*** Begin Patch\n*** Delete File: __pycache__/lib.pyc\n*** End Patch"
            },
            5,
            6,
            error=False,
        )
        actions = [self.edit, self.check, patch]
        self.assertTrue(observed(actions)["observed_pass"])
        patch.args["patchText"] = patch.args["patchText"].replace(
            "*** End Patch", "*** Delete File: module.py\n*** End Patch"
        )
        self.assertFalse(observed(actions)["observed_pass"])

    def test_disallow_overlap_incomplete_output_and_indirect_commands(self):
        self.edit.end = 3
        self.assertFalse(observed([self.edit, self.check])["observed_pass"])
        self.edit.end = 2
        self.check.result["truncated"] = True
        self.assertFalse(observed([self.edit, self.check])["observed_pass"])
        self.check.result["truncated"] = False
        self.check.args["cmd"] += " || true"
        self.assertFalse(observed([self.edit, self.check])["observed_pass"])

    def test_refused_repeat_does_not_verify_a_later_edit(self):
        refused = Action("exec_command", self.check.args, 7, 8, {}, True)
        result = observed(
            [self.edit, self.check, Action("file_edit", {}, 5, 6, error=False), refused]
        )
        self.assertFalse(result["observed_pass"])
        self.assertTrue(result["checks"][-1]["tool_error"])

    def test_names_must_support_summary(self):
        self.check.result["stderr"] = "Ran 1 test in 0.001s\nOK\n"
        with self.assertRaises(ValueError):
            observed([self.edit, self.check])
