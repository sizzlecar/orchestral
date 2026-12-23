import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

from action_trace import Action
from instruction_boundary import RESOLVE, evidence, overlap_checks


class InterfaceTests(unittest.TestCase):
    def test_before_edit_uses_completed_results_only(self):
        command = Action(
            "exec_command", {"cmd": "echo add_dirs"}, 0, 1, {"stdout": ""}, False
        )
        edit = Action("file_edit", {"new_text": RESOLVE}, 3, 3)
        for end, error in [(3, False), (4, False), (None, False), (2, True), (2, None)]:
            read = Action("file_read", {}, 1, end, {"content": RESOLVE}, error)
            flags = evidence("orch", [command, read, edit])
            self.assertFalse(any(flags.values()))
        command.result = {"stdout": RESOLVE}
        self.assertTrue(evidence("orch", [command, edit])["existing_call"])

    def test_native_outputs_exclude_metadata_and_user_arguments(self):
        for arm, result in [
            ("pi", {"content": [{"text": RESOLVE}]}),
            ("opencode", {"output": RESOLVE}),
        ]:
            read = Action("read", {}, 1, 2, result, False)
            edit = Action("edit", {}, 3, 4)
            check = Action("bash", {"command": "tool --add-dir x"}, 5, 6, {}, True)
            self.assertTrue(all(evidence(arm, [read, edit, check]).values()))
            read.result = {"content": [], "output": "", "metadata": RESOLVE}
            self.assertFalse(evidence(arm, [read, edit])["option_name"])

    def test_test_names_do_not_cross_layers_or_failed_suites(self):
        outcomes = {
            "provider": {
                "complete": True,
                "passed_names": ["overlapping_roots", "other"],
            },
            "cli-suite": {"complete": False, "passed_names": ["overlap_cli"]},
            "cli-second": {"complete": True, "passed_names": ["empty"]},
        }
        self.assertEqual(
            overlap_checks(outcomes), {"provider": ["overlapping_roots"], "cli": []}
        )
