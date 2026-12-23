import unittest

from validation_gaps import checks


class ValidationGapsTest(unittest.TestCase):
    def setUp(self):
        self.run_data = {
            "command": "cargo test -p parser",
            "start": 3,
            "end": 4,
            "exit": 0,
            "complete_output": True,
            "interactive": False,
            "tool_error": False,
            "output": "running 2 tests\ntest a ... ok\ntest b ... ok\ntest result: ok. 2 passed; 0 failed; 0 ignored\n",
        }
        self.edit = {"end": 2, "error": False}

    def snapshot(self, *runs):
        return checks({"commands": runs, "edit_observations": [self.edit]})

    def test_count_does_not_identify_the_suite_and_repeats_count_once(self):
        cmd = self.run_data
        other = dict(cmd, output=cmd["output"].replace("test a ", "test c "))
        moved = dict(cmd, command="cargo test -p handlers")
        self.assertEqual(len(self.snapshot(cmd, cmd, other, moved)), 3)
        early = dict(cmd, start=1)
        self.assertEqual(list(self.snapshot(early).values()), [False])
        self.assertEqual(list(self.snapshot(cmd, early).values()), [True])
        self.edit["end"] = None
        self.assertEqual(list(self.snapshot(cmd).values()), [False])

    def test_failed_or_incomplete_checks_are_not_witnesses(self):
        for field, value in [
            ("exit", 1),
            ("interactive", True),
            ("end", None),
            ("tool_error", True),
            ("complete_output", False),
            ("command", "cargo test || true"),
            ("output", self.run_data["output"].replace("2 passed", "0 passed")),
        ]:
            with self.subTest(field=field):
                self.assertFalse(self.snapshot({**self.run_data, field: value}))
