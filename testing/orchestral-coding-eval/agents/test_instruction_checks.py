import json
import tempfile
import unittest
from pathlib import Path

from instruction_checks import SENTINEL, help_lists, setup, verify

SCHEMA = {
    "documents": ["sources"],
    "source": ["path"],
    "bytes": ["size"],
    "total": ["sum"],
}


class InstructionTests(unittest.TestCase):
    def test_instruction_description_is_not_a_discoverable_subcommand(self):
        self.assertFalse(
            help_lists("  --prompt  Add project instructions", "instructions")
        )
        self.assertTrue(
            help_lists("Commands\n  instructions   Show rules", "instructions")
        )

    def test_utf8_order_and_cumulative_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name, dirs, expected in setup(Path(tmp)):
                if expected is None:
                    self.assertFalse(
                        verify(2, "", "unknown command", None, dirs[0], SCHEMA)
                    )
                    self.assertTrue(verify(2, "", "max_bytes", None, dirs[0], SCHEMA))
                    continue
                out = {
                    "sources": [{"path": p, "size": size} for p, size in expected],
                    "sum": sum(n for p, n in expected),
                }

                def ok(data, err="", dirs=dirs, expected=expected):
                    return verify(0, json.dumps(data), err, expected, dirs[0], SCHEMA)

                self.assertTrue(ok(out), name)
                self.assertFalse(ok(out, SENTINEL))
                self.assertFalse(ok({**out, "raw": SENTINEL}))
                self.assertFalse(ok({**out, "sum": out["sum"] + 1}))
                self.assertFalse(ok({**out, "sum": False}))
                if len(expected) > 1:
                    self.assertFalse(ok({**out, "sources": out["sources"][::-1]}))
                if expected:
                    self.assertFalse(
                        ok({**out, "sources": out["sources"] + out["sources"]})
                    )
                    original = out["sources"][0]
                    original["size"] = len(Path(original["path"]).read_text())
                    self.assertFalse(ok(out))
