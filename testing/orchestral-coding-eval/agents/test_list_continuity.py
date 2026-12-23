import copy
import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

from list_continuity import cases, compare, valid_reference


class ListContinuityTests(unittest.TestCase):
    def setUp(self):
        self.base = {}
        for key in cases([{"category": "tool", "id": "alpha"}]):
            exit_code, out, err = 0, "original\n", ""
            if key.endswith("_typo"):
                exit_code, out, err = 1, "", "unknown task: absent-from-catalog"
            elif key.endswith("_category"):
                exit_code, out, err = 2, "", "unexpected --category"
            self.base[key] = {"exit": exit_code, "stdout": out, "stderr": err}
        valid_reference(self.base)

    def test_help_requires_distinct_option_rows_and_a_successful_exit(self):
        probe = copy.deepcopy(self.base)
        help_result = probe["list_help"]
        for text, ok in [
            ("See --task <ID> with --category <NAME>", False),
            ("  --task <ID>\n    --category <NAME>\n", True),
            ("  --task <ID>\n  --category-name <NAME>", False),
        ]:
            help_result["stdout"] = text
            self.assertEqual(compare(self.base, probe)["help_has_both_options"], ok)
        help_result.update(stdout="--task <ID>\n--category <NAME>\n", exit=1)
        self.assertFalse(compare(self.base, probe)["help_has_both_options"])

    def test_legacy_output_and_failure_semantics_are_exact(self):
        probe = copy.deepcopy(self.base)
        probe["original_list"]["stdout"] += "\n"
        probe["validate_typo"]["stderr"] = "unrelated error"
        probe["run_category"]["exit"] = 0
        result = compare(self.base, probe)["same_as_original"]
        self.assertEqual(
            {k for k, ok in result.items() if not ok},
            {"original_list", "validate_typo", "run_category"},
        )
        with self.assertRaises(ValueError):
            valid_reference(probe)
        del probe["run_category"]
        with self.assertRaises(ValueError):
            compare(self.base, probe)

    def test_absence_is_checked_against_real_names(self):
        with self.assertRaises(ValueError):
            cases([{"id": "x", "category": "absent-from-catalog"}])
