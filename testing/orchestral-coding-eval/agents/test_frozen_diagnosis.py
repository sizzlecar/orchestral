import unittest

from diagnosis_production import MARK, production
from frozen_diagnosis import module_view


class ModuleTests(unittest.TestCase):
    def setUp(self):
        self.faulty = "fn old() {}\n" + MARK + "\n#[test] fn retained() {}\n}"

    def test_nested_fixture_is_not_a_second_module(self):
        fixture = r'    "#[cfg(test)]\nmod checks { #[test] fn nested() {} }\n",'
        submitted = (
            "fn updated() {}\n"
            + MARK
            + "\n#[test] fn additional() { write_file(\n"
            + fixture
            + "\n); }\n}"
        )
        with self.assertRaises(ValueError):
            production(self.faulty, submitted)
        body, changed = production(self.faulty, module_view(submitted))
        self.assertEqual(body, self.faulty.replace("old", "updated"))
        self.assertTrue(changed)
        self.assertEqual(module_view(self.faulty), self.faulty)

    def test_ambiguous_declarations_still_fail_closed(self):
        for text in (
            self.faulty + "\n" + MARK + "\n}",
            self.faulty + "\n#[cfg(test)] mod extra {}",
            "#[cfg(test)] fn before() {}\n" + self.faulty,
            self.faulty.replace(MARK, ""),
            self.faulty[:-1] + '\n  "#[cfg(test)]", #[cfg(test)] fn extra() {}\n}',
        ):
            with self.subTest(text=text), self.assertRaises(ValueError):
                production(self.faulty, module_view(text))
