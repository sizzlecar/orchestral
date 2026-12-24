import tempfile
import unittest
from pathlib import Path

from action_trace import Action
from test_suite_visibility import EARLY, LATE
from test_verification_rounds import command, step
from verification_coverage import HERE, evidence, study

CHECKS = [
    {
        "package": "demo",
        "fail_to_pass": ["module::first"],
        "pass_to_pass": ["module::guard"],
    }
]
EDIT = Action("file_edit", {}, 1, 1, {}, False)
GUARD = EARLY.replace("module::first", "module::guard")


class CoverageTest(unittest.TestCase):
    def test_registered_catalog_cannot_be_swapped_between_rotations(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for paired, filename, attempts in [
                (True, "2026-12-24-verify-repair-plan.json", 80),
                (False, "2026-12-24-a-9fbdcf6-registered.json", 300),
            ]:
                registered = HERE.parent / "reports" / filename
                (root / "plan.json").write_bytes(registered.read_bytes())
                plan, source, _, _ = study(root, paired)
                self.assertEqual(source, registered)
                self.assertEqual(len(plan["order"]), attempts)
                with self.assertRaisesRegex(ValueError, "different registered"):
                    study(root, not paired)

    def test_failed_package_never_earns_a_pass(self):
        output = EARLY + GUARD + LATE + "bind local HTTP fixture: PermissionDenied\n"
        result = evidence(
            [EDIT, command(2, stdout=output, exit_code=101), command(3, stdout=EARLY)],
            [step("file_edit"), step("exec_command"), step("exec_command")],
            CHECKS,
        )
        self.assertEqual(result["prior_both"], 1)
        self.assertEqual(result["later_target"], 1)
        self.assertEqual(result["later_both"], 0)
        self.assertEqual(result["both"], 0)

    def test_same_batch_and_partial_output_do_not_establish_coverage(self):
        for partial in (False, True):
            result = evidence(
                [
                    EDIT,
                    command(2, stdout=EARLY),
                    command(3, stdout=GUARD, truncated=partial),
                ],
                [step("file_edit"), step("exec_command"), step("exec_command")]
                if partial
                else [step("file_edit", "exec_command"), step("exec_command")],
                CHECKS,
            )
            self.assertEqual(result["both"], 0)
        result = evidence(
            [EDIT, command(2, stdout=EARLY), command(3, stdout=GUARD)],
            [step("file_edit"), step("exec_command", "exec_command")],
            CHECKS,
        )
        self.assertEqual(result["both"], 1)
