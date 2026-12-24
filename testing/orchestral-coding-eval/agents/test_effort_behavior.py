import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

from effort_behavior import CLI, MARK, MENU, extra, separate


class SupplementalEfforts(unittest.TestCase):
    def test_only_literal_inputs_inside_reviewed_tables(self):
        for path, position, value in (
            (CLI, 619, 'ReasoningPreference::Custom("effort:high".into()),'),
            (MENU, 495, '("effort:high", "effort:effort:high"),'),
        ):
            head = "before\n" * position
            tail = "after\n"
            before = head + tail
            self.assertEqual(extra(path, before, head + value + "\n" + tail), 1)
            for candidate in (
                head + value + "\n",
                head + value + "\nrun();\n" + tail,
                head + 'println!("test");\n' + tail,
                value + "\n" + before,
                before,
            ):
                with self.assertRaises(ValueError):
                    extra(path, before, candidate)

    def test_ambiguous_test_boundary_does_not_remove_code(self):
        self.assertEqual(separate("code" + MARK + " tests"), ["code", " tests"])
        for text in ("untouched", MARK + " code " + MARK):
            with self.assertRaises(ValueError):
                separate(text)
