import unittest
from pathlib import Path

from instruction_checks import verify
from instruction_distinct import CONTROL, EXTRA, validate


class AdditionalRoots(unittest.TestCase):
    def test_reference_must_change_and_deduplicate(self):
        first = ["AGENTS.md", 23]
        second = ["shared/AGENTS.md", 26]
        validate({CONTROL: [first], EXTRA: [first, second]})
        for sources in (
            [first],
            [first, first, second],
            [second, first],
            [first, first],
        ):
            with self.assertRaises(ValueError):
                validate({CONTROL: [first], EXTRA: sources})

    def test_parser_accepting_but_ignoring_extra_root_is_detected(self):
        cwd = Path("/fixture")
        schema = {
            "documents": ["files"],
            "source": ["path"],
            "bytes": ["size"],
            "total": ["total"],
        }
        out = '{"files":[{"path":"/fixture/AGENTS.md","size":23}],"total":23}'
        initial = [("/fixture/AGENTS.md", 23)]
        self.assertTrue(verify(0, out, "", initial, cwd, schema))
        self.assertFalse(
            verify(
                0, out, "", initial + [("/fixture/shared/AGENTS.md", 26)], cwd, schema
            )
        )
