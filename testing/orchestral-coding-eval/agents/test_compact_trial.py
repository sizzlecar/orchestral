"""Check the offline oracle against a reference and two one-change mutants."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

from compact_trial import CHECK, NAME
from practice_checks import run_probe

REFERENCE = r"""
const fs = require("node:fs")
const items = new Map()
try {
  const text = new TextDecoder("utf-8", {fatal:true}).decode(fs.readFileSync(0))
  for (const s of text.split(/\r?\n/)) {
    if (s === "") continue
    const {id, value} = JSON.parse(s)
    if (!id || typeof id !== "string" || !Number.isSafeInteger(value)) throw Error()
    items.delete(id)
    items.set(id, value)
  }
} catch { process.exit(2) }
fs.writeFileSync(process.argv[2], JSON.stringify([...items]))
console.log(items.size)
"""


@unittest.skipUnless(sys.platform == "darwin", "requires macOS grader isolation")
class Oracle(unittest.TestCase):
    def grade(self, source):
        with tempfile.TemporaryDirectory() as tmp:
            scratch = Path(tmp).resolve()
            root = scratch / "workspace"
            root.mkdir()
            (root / "compact.cjs").write_text(source)
            result, log = run_probe(NAME, root, scratch, checks=CHECK)
            self.assertTrue(log.startswith(b"{"), log[:900])
            flags = json.loads(log.splitlines()[0])
            self.assertEqual(len(flags), 14)
            self.assertEqual(result["behavior"], all(flags.values()))
            return {k for k, v in flags.items() if not v}

    def test_reference(self):
        self.assertEqual(self.grade(REFERENCE), set())

    def test_lossy_utf8(self):
        self.assertEqual(
            self.grade(REFERENCE.replace("fatal:true", "fatal:false")), {"encoding"}
        )

    def test_first_insertion_order(self):
        self.assertEqual(
            self.grade(REFERENCE.replace("items.delete(id)", "")), {"last_order"}
        )
